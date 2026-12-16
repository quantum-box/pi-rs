use async_trait::async_trait;
use futures_util::{StreamExt, stream};
use pi_rs_core::{CancellationToken, Error, Model, ModelEvent, ModelRequest, ModelStream, Outcome};
use pi_rs_durable::{
    images::{ImageLimits, ImageProcessor, ModelImageProfile, PreparedImage, UserImageAdmission},
    model::{DurableRequest, ProviderAdapter, ProviderAttempt, ProviderResultRequest},
    recovery::UncertainPolicy,
    runtime::{Config, Harness, Options},
};
use serde_json::{Value, json};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use uuid::Uuid;

struct Unused;
#[async_trait]
impl Model for Unused {
    async fn stream(&self, _: ModelRequest) -> Result<ModelStream, Error> {
        panic!("unexpected core model")
    }
}
#[derive(Default)]
struct Adapter {
    dispatched: Mutex<Vec<Value>>,
    cancel_on_image_admission: Option<CancellationToken>,
    cancel_on_context_validation: Option<CancellationToken>,
    context_checks_until_cancel: AtomicUsize,
}
#[async_trait]
impl ProviderAdapter for Adapter {
    fn validate_image_admission(&self, _: &ProviderResultRequest) -> Result<(), Error> {
        if let Some(cancel) = &self.cancel_on_image_admission {
            cancel.cancel();
        }
        if self.cancel_on_context_validation.is_some() {
            // The first check revalidates the adapter and the second checks
            // the saved conversation context immediately before staging.
            self.context_checks_until_cancel.store(2, Ordering::SeqCst);
        }
        Ok(())
    }

    fn id(&self) -> &str {
        "image-admission-test/v1"
    }
    fn supports_durable_blocks(&self) -> bool {
        if let Some(cancel) = &self.cancel_on_context_validation
            && self.context_checks_until_cancel.fetch_update(
                Ordering::SeqCst,
                Ordering::SeqCst,
                |checks| checks.checked_sub(1),
            ) == Ok(1)
        {
            cancel.cancel();
        }
        true
    }
    fn image_profile(&self, model: &str) -> Option<ModelImageProfile> {
        Some(ModelImageProfile {
            supports_images: true,
            limits: ImageLimits {
                max_width: if model == "second" { 25 } else { 12 },
                ..Default::default()
            },
        })
    }
    async fn prepare(&self, _: &ProviderAttempt, _: &ModelRequest) -> Result<Value, Error> {
        Ok(json!({}))
    }
    fn validate(&self, _: &ProviderAttempt, _: &ModelRequest, _: &Value) -> Result<(), Error> {
        Ok(())
    }
    async fn prepare_durable(
        &self,
        _: &ProviderAttempt,
        req: &DurableRequest,
    ) -> Result<Value, Error> {
        Ok(json!({"blocks": req.blocks}))
    }
    fn validate_durable(
        &self,
        _: &ProviderAttempt,
        req: &DurableRequest,
        body: &Value,
    ) -> Result<(), Error> {
        if body["blocks"] != json!(req.blocks) {
            return Err(Error::Config("blocks changed".into()));
        }
        Ok(())
    }
    async fn dispatch(
        &self,
        _: &ProviderAttempt,
        _: &ModelRequest,
        body: Value,
    ) -> Result<ModelStream, Error> {
        self.dispatched.lock().unwrap().push(body);
        Ok(stream::iter(vec![
            Ok(ModelEvent::Text("done".into())),
            Ok(ModelEvent::Complete {
                calls: vec![],
                usage: None,
            }),
        ])
        .boxed())
    }
}
#[derive(Default)]
struct Processor(Mutex<Vec<u32>>);
#[async_trait]
impl ImageProcessor for Processor {
    async fn prepare(
        &self,
        bytes: &[u8],
        _: &str,
        limits: ImageLimits,
    ) -> Result<Option<PreparedImage>, String> {
        self.0.lock().unwrap().push(limits.max_width);
        if bytes == b"bad" {
            return Err("broken image".into());
        }
        Ok(Some(PreparedImage {
            data: "bmV3".into(),
            mime_type: "image/png".into(),
            resized: None,
            converted_from: None,
        }))
    }
}
fn options() -> Options {
    Options {
        model: Arc::new(Unused),
        tools: vec![],
        restart_limit: 3,
        max_turns: 3,
        uncertain_policy: UncertainPolicy::InterruptedResult,
    }
}
fn config(model: &str) -> Config {
    Config {
        model: model.into(),
        system_prompt: String::new(),
        max_output_tokens: 100,
    }
}

#[cfg(all(feature = "builtin-images", feature = "openai-responses"))]
fn responses_test_image(size: u32) -> Value {
    use base64::{Engine, engine::general_purpose::STANDARD};

    let mut seed = 1u32;
    let pixels = image::RgbImage::from_fn(size, size, |_, _| {
        seed ^= seed << 13;
        seed ^= seed >> 17;
        seed ^= seed << 5;
        image::Rgb([seed as u8, (seed >> 8) as u8, (seed >> 16) as u8])
    });
    let mut bytes = std::io::Cursor::new(Vec::new());
    pixels
        .write_to(&mut bytes, image::ImageFormat::Png)
        .unwrap();
    json!({"type":"image","mimeType":"image/png","data":STANDARD.encode(bytes.into_inner())})
}

#[cfg(all(feature = "builtin-images", feature = "openai-responses"))]
#[tokio::test]
async fn responses_rejects_aggregate_image_overflow_before_admission() {
    use pi_rs_durable::{images::BuiltinImageProcessor, openai_responses::OpenAiResponsesAdapter};

    let big = responses_test_image(800);
    let small = responses_test_image(2);
    let fit = UserImageAdmission::new(Arc::new(BuiltinImageProcessor));
    let adapter = Arc::new(
        OpenAiResponsesAdapter::new("http://127.0.0.1:1/v1/responses", "fixture".into()).unwrap(),
    );
    let cancel = CancellationToken::new();
    for queued in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
        h.install_provider_adapter(adapter.clone()).unwrap();
        let id = h.create_conversation(config("gpt-4.1")).unwrap();
        h.select_provider_adapter(id, true).unwrap();
        if queued {
            h.submit(id, None, "keep this turn active".into()).unwrap();
        }
        h.submit_fitted_user_blocks(id, None, vec![big.clone()], &fit, &cancel)
            .await
            .unwrap();
        let before = h.conversation(id).unwrap();
        let error = h
            .submit_fitted_user_blocks(id, Some("retry".into()), vec![big.clone()], &fit, &cancel)
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("Responses request size limit"),
            "{error}"
        );
        let after = h.conversation(id).unwrap();
        assert_eq!(after.submissions.len(), before.submissions.len());
        assert_eq!(after.messages, before.messages);
        h.submit_fitted_user_blocks(id, Some("retry".into()), vec![small.clone()], &fit, &cancel)
            .await
            .unwrap();
    }
}

#[cfg(all(feature = "builtin-images", feature = "openai-responses"))]
#[test]
fn responses_rejects_task_image_overflow_against_target_context() {
    use durable_store::Store;
    use pi_rs_durable::{
        document::TaskDocuments,
        images::BuiltinImageProcessor,
        openai_responses::OpenAiResponsesAdapter,
        runtime::AdmissionOptions,
        session_membership::SessionMembership,
        task::{
            Checkpoint, Task, TaskOwner, TaskState,
            scheduler::{Handler, Registry, Step},
        },
    };

    struct SubmitImage {
        target: Uuid,
        image: Value,
    }

    impl Handler for SubmitImage {
        fn run(&self, _: &Task) -> Result<Step, String> {
            unreachable!()
        }

        fn run_with_documents(
            &self,
            _: &Task,
            docs: &mut TaskDocuments<'_>,
        ) -> Result<Step, String> {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            let fit = UserImageAdmission::new(Arc::new(BuiltinImageProcessor));
            let result = runtime.block_on(docs.submit_fitted_user_blocks_to_session_conversation(
                self.target,
                Some("task-image".into()),
                vec![self.image.clone()],
                &fit,
                AdmissionOptions::default(),
                None,
                None,
                &CancellationToken::new(),
            ));
            Ok(match result {
                Ok(()) => Step::Succeed(json!(null)),
                Err(error) => Step::Fail(format!("image staging failed: {error}")),
            })
        }
    }

    let image = responses_test_image(800);
    let fit = UserImageAdmission::new(Arc::new(BuiltinImageProcessor));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    for queued in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let adapter = Arc::new(
            OpenAiResponsesAdapter::new("http://127.0.0.1:1/v1/responses", "fixture".into())
                .unwrap(),
        );
        let mut h = Harness::open_paused(&path, options()).unwrap();
        h.install_provider_adapter(adapter).unwrap();
        let owner = h.create_conversation(config("gpt-4.1-mini")).unwrap();
        let target = h.create_conversation(config("gpt-4.1")).unwrap();
        h.select_provider_adapter(owner, true).unwrap();
        h.select_provider_adapter(target, true).unwrap();
        {
            let store = Store::open(&path).unwrap();
            let membership = SessionMembership::new(&store);
            let session = membership.create().unwrap();
            membership.enroll(session, owner).unwrap();
            membership.enroll(session, target).unwrap();
        }
        if queued {
            h.submit(target, None, "keep this turn active".into())
                .unwrap();
        }
        runtime
            .block_on(h.submit_fitted_user_blocks(
                target,
                None,
                vec![image.clone()],
                &fit,
                &CancellationToken::new(),
            ))
            .unwrap();
        let before = h.conversation(target).unwrap();
        let mut registry = Registry::default();
        registry.register(
            "image-overflow",
            true,
            SubmitImage {
                target,
                image: image.clone(),
            },
        );
        let mut tasks = h.attach_tasks(registry).unwrap();
        let task = Task::new(
            Uuid::new_v4(),
            TaskOwner::Conversation(owner),
            Checkpoint {
                phase: "start".into(),
                data: json!(null),
            },
            3,
        )
        .unwrap()
        .registered("image-overflow".into(), true);
        tasks.submit(&task).unwrap();
        assert!(tasks.tick(0).unwrap());
        let task = tasks.get(task.id()).unwrap().unwrap();
        assert!(
            matches!(task.state(), TaskState::Failed(reason)
                if reason.contains("image staging failed") && reason.contains("Responses request size limit")),
            "queued={queued}: {:?}",
            task.state()
        );
        drop(tasks);
        drop(h);
        let reopened = Harness::open_paused(&path, options()).unwrap();
        let after = reopened.conversation(target).unwrap();
        assert_eq!(after.submissions.len(), before.submissions.len());
        assert_eq!(after.messages, before.messages);
    }
}

#[cfg(all(feature = "builtin-images", feature = "openai-responses"))]
#[test]
fn responses_checks_task_followup_with_image_at_commit() {
    use durable_store::Store;
    use pi_rs_durable::{
        document::{Documents, TaskDocuments},
        images::BuiltinImageProcessor,
        openai_responses::OpenAiResponsesAdapter,
        runtime::AdmissionOptions,
        task::{
            Checkpoint, Task, TaskOwner, TaskState,
            scheduler::{Handler, Registry, Step},
        },
    };

    struct SubmitImageThenText {
        image: Value,
        duplicate: bool,
    }

    impl Handler for SubmitImageThenText {
        fn run(&self, _: &Task) -> Result<Step, String> {
            unreachable!()
        }

        fn run_with_documents(
            &self,
            _: &Task,
            docs: &mut TaskDocuments<'_>,
        ) -> Result<Step, String> {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            let fit = UserImageAdmission::new(Arc::new(BuiltinImageProcessor));
            runtime
                .block_on(docs.submit_fitted_user_blocks(
                    Some("task-image".into()),
                    vec![self.image.clone()],
                    &fit,
                    AdmissionOptions::default(),
                    None,
                    None,
                    &CancellationToken::new(),
                ))
                .expect("the image alone fits");
            let request_id = if self.duplicate {
                "task-image"
            } else {
                "task-follow-up"
            };
            docs.submit_input(request_id.into(), "x".repeat(2 * 1024 * 1024))
                .expect("the follow-up is staged before the commit check");
            if self.duplicate {
                docs.submit_input("task-follow-up".into(), "short follow-up".into())
                    .unwrap();
            }
            let address = tx_address();
            docs.get(&address).unwrap();
            docs.put(
                &address,
                json!({"staged":true}).as_object().unwrap().clone(),
            )
            .unwrap();
            Ok(Step::Succeed(json!(null)))
        }
    }

    let image = responses_test_image(800);
    for (queued, duplicate) in [(false, false), (true, false), (false, true)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let adapter = Arc::new(
            OpenAiResponsesAdapter::new("http://127.0.0.1:1/v1/responses", "fixture".into())
                .unwrap(),
        );
        let mut h = Harness::open_paused(&path, options()).unwrap();
        h.install_provider_adapter(adapter).unwrap();
        let id = h.create_conversation(config("gpt-4.1")).unwrap();
        h.select_provider_adapter(id, true).unwrap();
        if queued {
            h.submit(id, None, "keep this turn active".into()).unwrap();
        }
        let before = h.conversation(id).unwrap();
        let mut registry = Registry::default();
        registry.register(
            "image-then-text",
            true,
            SubmitImageThenText {
                image: image.clone(),
                duplicate,
            },
        );
        let mut tasks = h.attach_tasks(registry).unwrap();
        let task = Task::new(
            Uuid::new_v4(),
            TaskOwner::Conversation(id),
            Checkpoint {
                phase: "start".into(),
                data: json!(null),
            },
            3,
        )
        .unwrap()
        .registered("image-then-text".into(), true);
        tasks.submit(&task).unwrap();
        assert!(tasks.tick(0).unwrap());
        let task = tasks.get(task.id()).unwrap().unwrap();
        if duplicate {
            assert!(matches!(task.state(), TaskState::Succeeded(_)));
        } else {
            assert!(
                matches!(task.state(), TaskState::Failed(reason)
                    if reason.contains("Responses request size limit")),
                "queued={queued}: {:?}",
                task.state()
            );
        }
        drop(tasks);
        drop(h);

        let reopened = Harness::open_paused(&path, options()).unwrap();
        let after = reopened.conversation(id).unwrap();
        let store = Store::open(&path).unwrap();
        let document = Documents::new(&store).get(&tx_address()).unwrap();
        if duplicate {
            assert_eq!(after.submissions.len(), 2);
            assert!(after.submissions[0].input_blocks.is_some());
            assert_eq!(after.submissions[1].content, "short follow-up");
            assert!(document.is_some());
        } else {
            assert_eq!(after.submissions.len(), before.submissions.len());
            assert_eq!(after.messages, before.messages);
            assert!(after.content_blocks.is_empty());
            assert!(document.is_none());
        }
    }
}

struct Switch;
impl pi_rs_durable::task::scheduler::Handler for Switch {
    fn run(
        &self,
        _: &pi_rs_durable::task::Task,
    ) -> Result<pi_rs_durable::task::scheduler::Step, String> {
        unreachable!()
    }
    fn run_with_documents(
        &self,
        _: &pi_rs_durable::task::Task,
        docs: &mut pi_rs_durable::document::TaskDocuments<'_>,
    ) -> Result<pi_rs_durable::task::scheduler::Step, String> {
        docs.append_entry("model.switch", json!(null)).unwrap();
        docs.configure_runtime_at_checkpoint(config("second"))
            .unwrap();
        Ok(pi_rs_durable::task::scheduler::Step::Succeed(json!(null)))
    }
}
#[tokio::test]
async fn fit_admission_is_atomic_reopens_and_uses_current_model() {
    use pi_rs_durable::task::{Checkpoint, Task, TaskOwner, scheduler::Registry};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let adapter = Arc::new(Adapter::default());
    let processor = Arc::new(Processor::default());
    let fit = UserImageAdmission::new(processor.clone());
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_provider_adapter(adapter.clone()).unwrap();
    let id = h.create_conversation(config("first")).unwrap();
    h.select_provider_adapter(id, true).unwrap();
    let input = vec![
        json!({"type":"text","text":"look"}),
        json!({"type":"image","data":"aGk=","mimeType":"image/png"}),
        json!({"type":"image","data":"YmFk","mimeType":"image/png"}),
    ];
    let result = h
        .submit_fitted_user_blocks(
            id,
            Some("req".into()),
            input.clone(),
            &fit,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(result.notes.len(), 1);
    assert!(result.notes[0].contains("broken image"));
    let before = h.conversation(id).unwrap();
    let binding = before.content_blocks.values().next().unwrap();
    assert_eq!(binding.blocks[1]["data"], "bmV3");
    assert!(
        binding.blocks[2]["text"]
            .as_str()
            .unwrap()
            .contains("broken image")
    );
    assert!(
        !serde_json::to_string(&binding.blocks)
            .unwrap()
            .contains("YmFk")
    );
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_provider_adapter(adapter.clone()).unwrap();
    let retry = h
        .submit_fitted_user_blocks(
            id,
            Some("req".into()),
            input.clone(),
            &fit,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(retry, result);
    assert_eq!(processor.0.lock().unwrap().len(), 2);
    h.resume_conversation(id, &CancellationToken::new())
        .await
        .unwrap();
    assert!(
        adapter.dispatched.lock().unwrap()[0]
            .to_string()
            .contains("bmV3")
    );
    let fork = h.fork(id).unwrap();
    let mut registry = Registry::default();
    registry.register("switch", true, Switch);
    let mut scheduler = h.attach_tasks(registry).unwrap();
    let task = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(fork),
        Checkpoint {
            phase: "start".into(),
            data: json!(null),
        },
        3,
    )
    .unwrap()
    .registered("switch".into(), true);
    scheduler.submit(&task).unwrap();
    scheduler.tick(0).unwrap();
    drop(scheduler);
    let result2 = h
        .submit_fitted_user_blocks(
            fork,
            None,
            vec![input[1].clone()],
            &fit,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(result2.notes.is_empty());
    assert_eq!(*processor.0.lock().unwrap(), vec![12, 12, 25]);
    h.resume_conversation(fork, &CancellationToken::new())
        .await
        .unwrap();
    let forked = h.conversation(fork).unwrap();
    assert!(
        forked
            .content_blocks
            .values()
            .any(|b| b.blocks.iter().any(|v| v["data"] == "bmV3"))
    );
    drop(h);
    let h = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(
        h.conversation(fork).unwrap().content_blocks,
        forked.content_blocks
    );
}
#[tokio::test]
async fn cancelled_or_rejected_admission_saves_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let adapter = Arc::new(Adapter::default());
    h.install_provider_adapter(adapter).unwrap();
    let id = h.create_conversation(config("first")).unwrap();
    h.select_provider_adapter(id, true).unwrap();
    let fit = UserImageAdmission::new(Arc::new(Processor::default()));
    let cancel = CancellationToken::new();
    cancel.cancel();
    assert!(
        h.submit_fitted_user_blocks(
            id,
            None,
            vec![json!({"type":"image","data":"aGk=","mimeType":"image/png"})],
            &fit,
            &cancel
        )
        .await
        .is_err()
    );
    assert!(
        h.submit_fitted_user_blocks(
            id,
            None,
            vec![json!({"type":"bad"})],
            &fit,
            &CancellationToken::new()
        )
        .await
        .is_err()
    );
    assert!(h.conversation(id).unwrap().submissions.is_empty());
    assert!(h.conversation(id).unwrap().content_blocks.is_empty());
}

struct GateProcessor {
    ready: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    wake: Arc<tokio::sync::Notify>,
}
#[async_trait]
impl ImageProcessor for GateProcessor {
    async fn prepare(
        &self,
        _: &[u8],
        _: &str,
        _: ImageLimits,
    ) -> Result<Option<PreparedImage>, String> {
        self.ready.lock().unwrap().take().unwrap().send(()).unwrap();
        self.wake.notified().await;
        Ok(Some(PreparedImage {
            data: "bmV3".into(),
            mime_type: "image/png".into(),
            resized: None,
            converted_from: None,
        }))
    }
}
#[tokio::test]
async fn concurrent_model_switch_fences_inflight_fit() {
    use pi_rs_durable::task::{Checkpoint, Task, TaskOwner, scheduler::Registry};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_provider_adapter(Arc::new(Adapter::default()))
        .unwrap();
    let id = h.create_conversation(config("first")).unwrap();
    h.select_provider_adapter(id, true).unwrap();
    let mut registry = Registry::default();
    registry.register("switch", true, Switch);
    let mut scheduler = h.attach_tasks(registry).unwrap();
    let task = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(id),
        Checkpoint {
            phase: "start".into(),
            data: json!(null),
        },
        3,
    )
    .unwrap()
    .registered("switch".into(), true);
    scheduler.submit(&task).unwrap();
    let (ready, started) = std::sync::mpsc::channel();
    let wake = Arc::new(tokio::sync::Notify::new());
    let fit = UserImageAdmission::new(Arc::new(GateProcessor {
        ready: Mutex::new(Some(ready)),
        wake: wake.clone(),
    }));
    let worker = std::thread::spawn(move || {
        started.recv().unwrap();
        scheduler.tick(0).unwrap();
        wake.notify_one();
    });
    let result = h
        .submit_fitted_user_blocks(
            id,
            Some("stale".into()),
            vec![json!({"type":"image","data":"aGk=","mimeType":"image/png"})],
            &fit,
            &CancellationToken::new(),
        )
        .await;
    worker.join().unwrap();
    assert!(result.is_err());
    let c = h.conversation(id).unwrap();
    assert_eq!(c.config.model, "second");
    assert!(c.submissions.is_empty());
    assert!(c.content_blocks.is_empty());
}

#[tokio::test]
async fn scheduler_runs_only_after_fitted_admission() {
    let dir = tempfile::tempdir().unwrap();
    let adapter = Arc::new(Adapter::default());
    let mut scheduler = pi_rs_durable::runtime::Scheduler::open_with_provider_adapter(
        dir.path().join("db"),
        options(),
        Default::default(),
        adapter.clone(),
    )
    .unwrap();
    let id = scheduler.create_conversation(config("first")).unwrap();
    scheduler.select_provider_adapter(id, true).unwrap();
    let fit = UserImageAdmission::new(Arc::new(Processor::default()));
    scheduler
        .submit_fitted_user_blocks(
            id,
            None,
            vec![json!({"type":"image","data":"aGk=","mimeType":"image/png"})],
            &fit,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    scheduler.wait(id).await.unwrap();
    assert!(
        adapter.dispatched.lock().unwrap()[0]
            .to_string()
            .contains("bmV3")
    );
    scheduler.shutdown().await.unwrap();
}

struct GatedAdapter {
    inner: Adapter,
    started: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
    first: std::sync::atomic::AtomicBool,
}
impl GatedAdapter {
    fn new() -> Self {
        Self {
            inner: Adapter::default(),
            started: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
            first: std::sync::atomic::AtomicBool::new(true),
        }
    }
}
#[async_trait]
impl ProviderAdapter for GatedAdapter {
    fn id(&self) -> &str {
        self.inner.id()
    }
    fn supports_durable_blocks(&self) -> bool {
        true
    }
    fn image_profile(&self, model: &str) -> Option<ModelImageProfile> {
        self.inner.image_profile(model)
    }
    async fn prepare(&self, a: &ProviderAttempt, r: &ModelRequest) -> Result<Value, Error> {
        self.inner.prepare(a, r).await
    }
    fn validate(&self, a: &ProviderAttempt, r: &ModelRequest, v: &Value) -> Result<(), Error> {
        self.inner.validate(a, r, v)
    }
    async fn prepare_durable(
        &self,
        a: &ProviderAttempt,
        r: &DurableRequest,
    ) -> Result<Value, Error> {
        self.inner.prepare_durable(a, r).await
    }
    fn validate_durable(
        &self,
        a: &ProviderAttempt,
        r: &DurableRequest,
        v: &Value,
    ) -> Result<(), Error> {
        self.inner.validate_durable(a, r, v)
    }
    async fn dispatch(
        &self,
        a: &ProviderAttempt,
        r: &ModelRequest,
        v: Value,
    ) -> Result<ModelStream, Error> {
        if self.first.swap(false, std::sync::atomic::Ordering::SeqCst) {
            self.started.add_permits(1);
            self.release.acquire().await.unwrap().forget();
        }
        self.inner.dispatch(a, r, v).await
    }
}
fn image_block() -> Value {
    json!({"type":"image","data":"aGk=","mimeType":"image/png"})
}

const IMAGE_HOST_FAILURE: &str = "fixture failure after staging";

enum ImageHostCompletion {
    Success,
    ToolFailure,
    HostError,
    WithChild { image_first: bool },
    AfterChildWake { start_new_child: bool },
    ObserveAbort(std::sync::mpsc::Sender<[Result<(), String>; 2]>),
}

struct ImageHostTool {
    admission: Arc<UserImageAdmission>,
    completion: ImageHostCompletion,
    target: Arc<std::sync::Mutex<Option<Uuid>>>,
    entered: Arc<std::sync::atomic::AtomicUsize>,
}

struct YieldingImageProcessor(Arc<Processor>);

#[async_trait]
impl ImageProcessor for YieldingImageProcessor {
    async fn prepare(
        &self,
        bytes: &[u8],
        mime: &str,
        limits: ImageLimits,
    ) -> Result<Option<PreparedImage>, String> {
        tokio::task::yield_now().await;
        self.0.prepare(bytes, mime, limits).await
    }
}

#[async_trait]
impl pi_rs_core::Tool for ImageHostTool {
    fn spec(&self) -> pi_rs_core::ToolSpec {
        pi_rs_core::ToolSpec {
            name: "stage_image".into(),
            description: String::new(),
            parameters: json!({"type":"object"}),
        }
    }
    async fn invoke(&self, _: Value, _: pi_rs_core::ToolContext) -> pi_rs_core::Outcome {
        unreachable!()
    }
}

#[async_trait]
impl pi_rs_durable::async_task_tool::DurableAsyncTool for ImageHostTool {
    async fn execute_durable(
        &self,
        _: Value,
        _: pi_rs_core::ToolContext,
        resume: pi_rs_durable::async_task_tool::DurableToolResume,
        host: &dyn pi_rs_durable::async_task_tool::DurableTaskHost,
    ) -> Result<pi_rs_durable::async_task_tool::DurableToolStep, String> {
        use pi_rs_durable::async_task_tool::{
            AsyncTaskResult, DurableToolStep, DurableWait, FittedTaskInput,
        };
        self.entered
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let request = || FittedTaskInput {
            target: *self.target.lock().unwrap(),
            request_id: Some("image-from-tool".into()),
            blocks: vec![image_block()],
            admission: self.admission.clone(),
            options: Default::default(),
            notify: None,
            entry: Some(pi_rs_durable::input_entry::InputEntry {
                kind: "app.host-image".into(),
                data: Some(json!(null)),
            }),
        };
        match self.completion {
            ImageHostCompletion::WithChild { image_first } => {
                if image_first {
                    host.submit_fitted_user_blocks(request()).await?;
                    host.start_child("child", "image_host_child", json!({}))
                        .await?;
                } else {
                    host.start_child("child", "image_host_child", json!({}))
                        .await?;
                    // A table write takes precedence even over malformed metadata.
                    let mut invalid = request();
                    invalid.entry.as_mut().unwrap().kind.clear();
                    assert_eq!(
                        host.submit_fitted_user_blocks(invalid).await,
                        Err(pi_rs_durable::document::Error::ReadAfterWrite.to_string())
                    );
                    host.submit_fitted_user_blocks(request()).await?;
                }
            }
            ImageHostCompletion::AfterChildWake { start_new_child } => {
                let child = host
                    .start_child("child", "image_host_child", json!({}))
                    .await?;
                let Some(checkpoint) = resume.checkpoint else {
                    return Ok(DurableToolStep::Park {
                        checkpoint: json!({"child_id": child.task_id()}),
                        wait: DurableWait::All(vec![child]),
                    });
                };
                assert_eq!(checkpoint, json!({"child_id": child.task_id()}));
                assert_eq!(resume.ended, vec![child.task_id()]);
                assert_eq!(
                    host.child_result(&child).await?,
                    Some(AsyncTaskResult::Outcome(Outcome::Succeeded(
                        "child completed".into()
                    )))
                );
                if start_new_child {
                    host.start_child("other-child", "image_host_child", json!({}))
                        .await?;
                }
                host.submit_fitted_user_blocks(request()).await?;
            }
            ImageHostCompletion::ObserveAbort(ref results) => {
                // Poll the processor first. Keep the waiter alive when its peer fails.
                let (preparing, waiting) = tokio::join!(
                    biased;
                    host.submit_fitted_user_blocks(request()),
                    host.submit_fitted_user_blocks(request())
                );
                results.send([preparing, waiting]).unwrap();
                return Err("fixture aborted".into());
            }
            _ => {
                tokio::try_join!(
                    host.submit_fitted_user_blocks(request()),
                    host.submit_fitted_user_blocks(request())
                )?;
            }
        }
        let outcome = match self.completion {
            ImageHostCompletion::Success
            | ImageHostCompletion::WithChild { .. }
            | ImageHostCompletion::AfterChildWake { .. } => Outcome::Succeeded("staged".into()),
            ImageHostCompletion::ToolFailure => Outcome::Failed(IMAGE_HOST_FAILURE.into()),
            ImageHostCompletion::HostError => return Err(IMAGE_HOST_FAILURE.into()),
            ImageHostCompletion::ObserveAbort(_) => unreachable!(),
        };
        Ok(DurableToolStep::Complete(outcome))
    }
}

struct ImageHostAdapter {
    calls: std::sync::atomic::AtomicUsize,
    inner: Adapter,
}

#[cfg(unix)]
struct KillImageHostTool(ImageHostTool);

#[cfg(unix)]
#[async_trait]
impl pi_rs_core::Tool for KillImageHostTool {
    fn spec(&self) -> pi_rs_core::ToolSpec {
        pi_rs_core::Tool::spec(&self.0)
    }
    async fn invoke(&self, _: Value, _: pi_rs_core::ToolContext) -> pi_rs_core::Outcome {
        unreachable!()
    }
}

#[cfg(unix)]
#[async_trait]
impl pi_rs_durable::async_task_tool::DurableAsyncTool for KillImageHostTool {
    async fn execute_durable(
        &self,
        input: Value,
        context: pi_rs_core::ToolContext,
        resume: pi_rs_durable::async_task_tool::DurableToolResume,
        host: &dyn pi_rs_durable::async_task_tool::DurableTaskHost,
    ) -> Result<pi_rs_durable::async_task_tool::DurableToolStep, String> {
        let _staged = pi_rs_durable::async_task_tool::DurableAsyncTool::execute_durable(
            &self.0, input, context, resume, host,
        )
        .await?;
        let marker = std::path::PathBuf::from(std::env::var_os("PI_HOST_IMAGE_READY").unwrap());
        let temporary = marker.with_extension("tmp");
        std::fs::write(&temporary, b"staged").map_err(|error| error.to_string())?;
        std::fs::rename(temporary, marker).map_err(|error| error.to_string())?;
        std::future::pending().await
    }
}

#[cfg(unix)]
fn checkpointable_image_recovery_setup(
    stop_after_staging: bool,
    replay_safe: bool,
    processor: Arc<Processor>,
) -> (Options, pi_rs_durable::task_scheduler::Registry) {
    use pi_rs_durable::async_task_tool::{
        DurableAsyncTool, ReplaySafeAuthorization, UnsafeDurableAuthorization,
        register_conversation_replay_safe_durable_tool, register_conversation_unsafe_durable_tool,
    };
    let base = ImageHostTool {
        admission: Arc::new(UserImageAdmission::new(processor)),
        completion: ImageHostCompletion::Success,
        target: Arc::default(),
        entered: Arc::default(),
    };
    let host: Arc<dyn DurableAsyncTool> = if stop_after_staging {
        Arc::new(KillImageHostTool(base))
    } else {
        Arc::new(base)
    };
    let mut registry = pi_rs_durable::task_scheduler::Registry::default();
    let tool = if replay_safe {
        register_conversation_replay_safe_durable_tool(
            &mut registry,
            host,
            "image-host-v1",
            1,
            vec![],
            ReplaySafeAuthorization::host_attests_replay_safe(),
        )
    } else {
        register_conversation_unsafe_durable_tool(
            &mut registry,
            host,
            "image-host-v1",
            1,
            vec![],
            UnsafeDurableAuthorization::interruption_requires_reconciliation(),
        )
    }
    .unwrap();
    let mut options = options();
    if !replay_safe {
        options.uncertain_policy = UncertainPolicy::RequireReconciliation;
    }
    options.tools.push(tool.register());
    (options, registry)
}

#[cfg(unix)]
#[tokio::test]
async fn checkpointable_image_kill_worker() {
    let Some(dir) = std::env::var_os("PI_HOST_IMAGE_KILL_DIR") else {
        return;
    };
    let dir = std::path::PathBuf::from(dir);
    let (options, registry) = checkpointable_image_recovery_setup(
        true,
        std::env::var_os("PI_HOST_IMAGE_UNSAFE").is_none(),
        Arc::new(Processor::default()),
    );
    let adapter = Arc::new(ImageHostAdapter {
        calls: 0.into(),
        inner: Adapter::default(),
    });
    let mut owner = pi_rs_durable::runtime::RuntimeOwner::open_with_provider_adapter(
        dir.join("db"),
        options,
        Default::default(),
        registry,
        adapter,
    )
    .unwrap();
    let scheduler = owner.scheduler_mut();
    let id = scheduler.create_conversation(config("first")).unwrap();
    scheduler.select_provider_adapter(id, true).unwrap();
    std::fs::write(dir.join("conversation"), id.to_string()).unwrap();
    scheduler.submit(id, None, "start".into()).unwrap();
    std::future::pending::<()>().await;
}

#[cfg(unix)]
#[tokio::test]
async fn killed_checkpointable_tool_image_replays_once_after_reopen() {
    struct Kill(std::process::Child);
    impl Drop for Kill {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("ready");
    let mut child = Kill(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "checkpointable_image_kill_worker"])
            .env("PI_HOST_IMAGE_KILL_DIR", dir.path())
            .env("PI_HOST_IMAGE_READY", &marker)
            .spawn()
            .unwrap(),
    );
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while !marker.exists() {
            if let Some(status) = child.0.try_wait().expect("failed to inspect image worker") {
                panic!("image worker exited before staging: {status}");
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("worker never staged the image");
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    let id: Uuid = std::fs::read_to_string(dir.path().join("conversation"))
        .unwrap()
        .parse()
        .unwrap();
    let path = dir.path().join("db");
    {
        let h = Harness::open_paused(&path, options()).unwrap();
        assert!(
            !h.conversation(id)
                .unwrap()
                .submissions
                .iter()
                .any(|input| input.request_id.as_deref() == Some("image-from-tool"))
        );
    }
    let processor = Arc::new(Processor::default());
    let (runtime_options, registry) =
        checkpointable_image_recovery_setup(false, true, processor.clone());
    let adapter = Arc::new(ImageHostAdapter {
        calls: 1.into(),
        inner: Adapter::default(),
    });
    let mut owner = pi_rs_durable::runtime::RuntimeOwner::open_with_provider_adapter(
        &path,
        runtime_options,
        Default::default(),
        registry,
        adapter,
    )
    .unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        owner.scheduler_mut().wait(id),
    )
    .await
    .expect("recovered conversation did not settle")
    .unwrap();
    let state = owner.scheduler().conversation(id).unwrap();
    let inputs: Vec<_> = state
        .submissions
        .iter()
        .filter(|input| input.request_id.as_deref() == Some("image-from-tool"))
        .collect();
    assert_eq!(inputs.len(), 1);
    assert_eq!(
        inputs[0].input_blocks.as_ref().unwrap().blocks[0]["data"],
        "bmV3"
    );
    assert_eq!(
        inputs[0].input_entry.as_ref().unwrap().entry.data,
        Some(json!(null))
    );
    let message_id = inputs[0].input_entry.as_ref().unwrap().message_id;
    assert_eq!(processor.0.lock().unwrap().as_slice(), &[12]);
    owner.shutdown().await.unwrap();
    let reopened = Harness::open_paused(&path, options()).unwrap();
    let state = reopened.conversation(id).unwrap();
    let inputs: Vec<_> = state
        .submissions
        .iter()
        .filter(|input| input.request_id.as_deref() == Some("image-from-tool"))
        .collect();
    assert_eq!(inputs.len(), 1);
    assert_eq!(
        inputs[0].input_entry.as_ref().unwrap().message_id,
        message_id
    );
    assert_eq!(
        inputs[0].input_entry.as_ref().unwrap().entry.data,
        Some(json!(null))
    );
    assert_eq!(
        inputs[0].input_blocks.as_ref().unwrap().blocks[0]["data"],
        "bmV3"
    );
}

#[async_trait]
impl ProviderAdapter for ImageHostAdapter {
    fn id(&self) -> &str {
        self.inner.id()
    }
    fn supports_durable_blocks(&self) -> bool {
        true
    }
    fn image_profile(&self, model: &str) -> Option<ModelImageProfile> {
        self.inner.image_profile(model)
    }
    async fn prepare(&self, a: &ProviderAttempt, r: &ModelRequest) -> Result<Value, Error> {
        self.inner.prepare(a, r).await
    }
    fn validate(&self, a: &ProviderAttempt, r: &ModelRequest, body: &Value) -> Result<(), Error> {
        self.inner.validate(a, r, body)
    }
    async fn prepare_durable(
        &self,
        a: &ProviderAttempt,
        r: &DurableRequest,
    ) -> Result<Value, Error> {
        self.inner.prepare_durable(a, r).await
    }
    fn validate_durable(
        &self,
        a: &ProviderAttempt,
        r: &DurableRequest,
        body: &Value,
    ) -> Result<(), Error> {
        self.inner.validate_durable(a, r, body)
    }
    async fn dispatch(
        &self,
        _: &ProviderAttempt,
        _: &ModelRequest,
        _: Value,
    ) -> Result<ModelStream, Error> {
        let calls = if self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            vec![pi_rs_core::ToolCall {
                id: "image-call".into(),
                name: "stage_image".into(),
                arguments: "{}".into(),
            }]
        } else {
            Vec::new()
        };
        Ok(stream::iter(vec![Ok(ModelEvent::Complete { calls, usage: None })]).boxed())
    }
}

#[cfg(unix)]
#[tokio::test]
async fn killed_unsafe_checkpointable_image_requires_reconciliation() {
    use pi_rs_durable::task::TaskState;
    use pi_rs_durable::task_store::TaskStore;
    struct Kill(std::process::Child);
    impl Drop for Kill {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let marker = dir.path().join("ready");
    let mut child = Kill(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "checkpointable_image_kill_worker"])
            .env("PI_HOST_IMAGE_KILL_DIR", dir.path())
            .env("PI_HOST_IMAGE_READY", &marker)
            .env("PI_HOST_IMAGE_UNSAFE", "1")
            .spawn()
            .unwrap(),
    );
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        while !marker.exists() {
            if let Some(status) = child.0.try_wait().unwrap() {
                panic!("unsafe image worker exited before staging: {status}");
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("unsafe worker never staged the image");
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    let id: Uuid = std::fs::read_to_string(dir.path().join("conversation"))
        .unwrap()
        .parse()
        .unwrap();
    let path = dir.path().join("db");
    let processor = Arc::new(Processor::default());
    let (runtime_options, registry) =
        checkpointable_image_recovery_setup(false, false, processor.clone());
    let adapter = Arc::new(ImageHostAdapter {
        calls: 1.into(),
        inner: Adapter::default(),
    });
    let mut owner = pi_rs_durable::runtime::RuntimeOwner::open_with_provider_adapter(
        &path,
        runtime_options,
        Default::default(),
        registry,
        adapter,
    )
    .unwrap();
    let store = durable_store::Store::open(&path).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let tasks = TaskStore::new(&store).list().unwrap();
            if tasks.iter().any(|task| matches!(task.task.state(), TaskState::Failed(reason) if reason.contains("reconciliation"))) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }).await.expect("unsafe task did not reach reconciliation");
    assert!(
        processor.0.lock().unwrap().is_empty(),
        "unsafe tool was executed again"
    );
    assert!(
        !owner
            .scheduler()
            .conversation(id)
            .unwrap()
            .submissions
            .iter()
            .any(|input| input.request_id.as_deref() == Some("image-from-tool"))
    );
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        owner.scheduler_mut().wait(id),
    )
    .await
    .expect("conversation did not block")
    .unwrap();
    let (operation, reason) = owner
        .scheduler()
        .blocked(id)
        .unwrap()
        .expect("unsafe conversation must block");
    assert!(reason.contains("reconciliation"), "{reason}");
    owner.shutdown().await.unwrap();
    let reopened = Harness::open_paused(&path, options()).unwrap();
    assert!(
        !reopened
            .conversation(id)
            .unwrap()
            .submissions
            .iter()
            .any(|input| input.request_id.as_deref() == Some("image-from-tool"))
    );
    let tasks = TaskStore::new(&store).list().unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(
        tasks[0].task.owner(),
        &pi_rs_durable::task::TaskOwner::Conversation(id)
    );
    assert!(
        matches!(tasks[0].task.state(), TaskState::Failed(reason) if reason.contains("reconciliation"))
    );
    drop(reopened);
    let (runtime_options, registry) =
        checkpointable_image_recovery_setup(false, false, processor.clone());
    let adapter = Arc::new(ImageHostAdapter {
        calls: 1.into(),
        inner: Adapter::default(),
    });
    let mut owner = pi_rs_durable::runtime::RuntimeOwner::open_with_provider_adapter(
        &path,
        runtime_options,
        Default::default(),
        registry,
        adapter,
    )
    .unwrap();
    assert_eq!(owner.scheduler().blocked(id).unwrap().unwrap().0, operation);
    owner
        .scheduler_mut()
        .reconcile(
            id,
            operation,
            pi_rs_core::Outcome::Succeeded("verified externally".into()),
        )
        .unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        owner.scheduler_mut().wait(id),
    )
    .await
    .expect("reconciled conversation did not finish")
    .unwrap();
    assert!(owner.scheduler().blocked(id).unwrap().is_none());
    assert!(
        processor.0.lock().unwrap().is_empty(),
        "reconciliation reran unsafe image processing"
    );
    assert!(
        !owner
            .scheduler()
            .conversation(id)
            .unwrap()
            .submissions
            .iter()
            .any(|input| input.request_id.as_deref() == Some("image-from-tool"))
    );
    owner.shutdown().await.unwrap();
}

#[tokio::test]
async fn checkpointable_tool_stages_concurrent_duplicate_image_input_once() {
    use pi_rs_durable::async_task_tool::{
        ReplaySafeAuthorization, register_conversation_replay_safe_durable_tool,
    };
    use pi_rs_durable::runtime::Scheduler;
    use pi_rs_durable::task_scheduler::Registry;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let processor = Arc::new(Processor::default());
    let mut registry = Registry::default();
    let tool = register_conversation_replay_safe_durable_tool(
        &mut registry,
        Arc::new(ImageHostTool {
            admission: Arc::new(UserImageAdmission::new(Arc::new(YieldingImageProcessor(
                processor.clone(),
            )))),
            completion: ImageHostCompletion::Success,
            target: Arc::default(),
            entered: Arc::default(),
        }),
        "image-host-v1",
        1,
        vec![],
        ReplaySafeAuthorization::host_attests_replay_safe(),
    )
    .unwrap();
    let mut opts = options();
    opts.tools.push(tool.register());
    let adapter = Arc::new(ImageHostAdapter {
        calls: 0.into(),
        inner: Adapter::default(),
    });
    let mut scheduler =
        Scheduler::open_with_provider_adapter(&path, opts, Default::default(), adapter).unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    let id = scheduler.create_conversation(config("first")).unwrap();
    scheduler.select_provider_adapter(id, true).unwrap();
    scheduler.submit(id, None, "start".into()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(15), scheduler.wait(id))
        .await
        .unwrap()
        .unwrap();
    let state = scheduler.conversation(id).unwrap();
    assert_eq!(
        state
            .submissions
            .iter()
            .filter(|input| input.request_id.as_deref() == Some("image-from-tool"))
            .count(),
        1
    );
    assert!(state.submissions.iter().any(|input| {
        input
            .input_blocks
            .as_ref()
            .is_some_and(|value| value.blocks[0]["data"] == "bmV3")
    }));
    let image_input = state
        .submissions
        .iter()
        .find(|input| input.request_id.as_deref() == Some("image-from-tool"))
        .unwrap();
    let binding = image_input.input_entry.as_ref().unwrap();
    assert_eq!(binding.entry.kind, "app.host-image");
    assert_eq!(binding.entry.data, Some(json!(null)));
    assert_eq!(
        binding.message_id,
        image_input.input_blocks.as_ref().unwrap().message_id
    );
    let message_id = binding.message_id;
    assert_eq!(processor.0.lock().unwrap().as_slice(), &[12]);
    driver.shutdown().unwrap();
    scheduler.shutdown().await.unwrap();
    let mut reopened = Scheduler::open_with_provider_adapter(
        &path,
        options(),
        Default::default(),
        Arc::new(Adapter::default()),
    )
    .unwrap();
    let state = reopened.conversation(id).unwrap();
    let input = state
        .submissions
        .iter()
        .find(|input| input.request_id.as_deref() == Some("image-from-tool"))
        .unwrap();
    let binding = input.input_entry.as_ref().unwrap();
    assert_eq!(binding.message_id, message_id);
    assert_eq!(binding.entry.data, Some(json!(null)));
    assert_eq!(
        input.input_blocks.as_ref().unwrap().blocks[0]["data"],
        "bmV3"
    );
    let capture = reopened.session_entries_start(id).unwrap();
    let tree = reopened.session_tree(&capture).unwrap();
    let entry = tree
        .entries
        .iter()
        .find(|entry| entry.entry.id() == message_id)
        .expect("tool input must retain its identity in the reopened session tree");
    let pi_rs_durable::runtime::SessionEntry::Message(entry) = &entry.entry else {
        panic!("tool input must be a message entry");
    };
    assert_eq!(entry.input_entry.as_ref().unwrap().kind, "app.host-image");
    assert_eq!(entry.input_entry.as_ref().unwrap().data, Some(json!(null)));
    assert_eq!(entry.blocks.as_ref().unwrap()[0]["data"], "bmV3");
    let fork = reopened.fork_by_entry_id(id, message_id).unwrap();
    let fork_tree = reopened
        .session_tree(&reopened.session_entries_start(fork).unwrap())
        .unwrap();
    let inherited = fork_tree
        .entries
        .iter()
        .find(|entry| entry.entry.id() == message_id)
        .expect("fork must retain the original tool input identity");
    let pi_rs_durable::runtime::SessionEntry::Message(inherited) = &inherited.entry else {
        panic!("inherited input must be a message entry");
    };
    assert_eq!(inherited.input_entry, entry.input_entry);
    assert_eq!(inherited.blocks, entry.blocks);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn checkpointable_tool_image_target_requires_same_session() {
    use pi_rs_durable::async_task_tool::{
        ReplaySafeAuthorization, register_conversation_replay_safe_durable_tool,
    };
    use pi_rs_durable::runtime::Scheduler;
    use pi_rs_durable::session_membership::SessionMembership;
    use pi_rs_durable::task_scheduler::Registry;
    for authorized in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let processor = Arc::new(Processor::default());
        let target = Arc::new(std::sync::Mutex::new(None));
        let entered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut registry = Registry::default();
        let tool = register_conversation_replay_safe_durable_tool(
            &mut registry,
            Arc::new(ImageHostTool {
                admission: Arc::new(UserImageAdmission::new(processor.clone())),
                completion: ImageHostCompletion::Success,
                target: target.clone(),
                entered: entered.clone(),
            }),
            "image-host-v1",
            1,
            vec![],
            ReplaySafeAuthorization::host_attests_replay_safe(),
        )
        .unwrap();
        let mut opts = options();
        opts.tools.push(tool.register());
        let adapter = Arc::new(ImageHostAdapter {
            calls: 0.into(),
            inner: Adapter::default(),
        });
        let mut scheduler =
            Scheduler::open_with_provider_adapter(&path, opts, Default::default(), adapter)
                .unwrap();
        let driver = scheduler.start_tasks(registry).unwrap();
        let owner = scheduler.create_conversation(config("first")).unwrap();
        let other = scheduler.create_conversation(config("first")).unwrap();
        scheduler.select_provider_adapter(owner, true).unwrap();
        scheduler.select_provider_adapter(other, true).unwrap();
        *target.lock().unwrap() = Some(other);
        let store = durable_store::Store::open(&path).unwrap();
        let membership = SessionMembership::new(&store);
        let session = membership.create().unwrap();
        membership.enroll(session, owner).unwrap();
        if authorized {
            membership.enroll(session, other).unwrap();
        }
        scheduler.submit(owner, None, "start".into()).unwrap();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(15), scheduler.wait(owner))
            .await
            .expect("tool must settle");
        let inputs = scheduler.conversation(other).unwrap().submissions;
        let received = inputs
            .iter()
            .filter(|input| input.request_id.as_deref() == Some("image-from-tool"))
            .count();
        assert_eq!(received, usize::from(authorized));
        assert!(entered.load(std::sync::atomic::Ordering::SeqCst) > 0);
        assert_eq!(processor.0.lock().unwrap().len(), usize::from(authorized));
        driver.shutdown().unwrap();
        scheduler.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn checkpointable_tool_error_result_commits_images_but_execution_error_rolls_back() {
    use pi_rs_durable::async_task_tool::{
        ReplaySafeAuthorization, register_conversation_replay_safe_durable_tool,
    };
    use pi_rs_durable::runtime::Scheduler;
    use pi_rs_durable::session_membership::SessionMembership;
    use pi_rs_durable::task::{TaskOwner, TaskState, scheduler::Registry};
    use pi_rs_durable::task_store::TaskStore;

    for completion in [
        ImageHostCompletion::ToolFailure,
        ImageHostCompletion::HostError,
    ] {
        let commits_input = matches!(completion, ImageHostCompletion::ToolFailure);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let processor = Arc::new(Processor::default());
        let target = Arc::new(Mutex::new(None));
        let mut registry = Registry::default();
        let tool = register_conversation_replay_safe_durable_tool(
            &mut registry,
            Arc::new(ImageHostTool {
                admission: Arc::new(UserImageAdmission::new(processor.clone())),
                completion,
                target: target.clone(),
                entered: Arc::default(),
            }),
            "image-host-v1",
            1,
            vec![],
            ReplaySafeAuthorization::host_attests_replay_safe(),
        )
        .unwrap();
        let mut opts = options();
        opts.tools.push(tool.register());
        let adapter = Arc::new(ImageHostAdapter {
            calls: 0.into(),
            inner: Adapter::default(),
        });
        let mut scheduler =
            Scheduler::open_with_provider_adapter(&path, opts, Default::default(), adapter)
                .unwrap();
        let driver = scheduler.start_tasks(registry).unwrap();
        let owner = scheduler.create_conversation(config("first")).unwrap();
        let other = scheduler.create_conversation(config("first")).unwrap();
        scheduler.select_provider_adapter(owner, true).unwrap();
        scheduler.select_provider_adapter(other, true).unwrap();
        *target.lock().unwrap() = Some(other);
        let store = durable_store::Store::open(&path).unwrap();
        let membership = SessionMembership::new(&store);
        let session = membership.create().unwrap();
        membership.enroll(session, owner).unwrap();
        membership.enroll(session, other).unwrap();

        scheduler.submit(owner, None, "start".into()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(15), scheduler.wait(owner))
            .await
            .expect("tool must settle")
            .unwrap();
        assert_eq!(processor.0.lock().unwrap().as_slice(), &[12]);
        if commits_input {
            let source = scheduler.conversation(owner).unwrap();
            assert!(
                source
                    .tool_results
                    .iter()
                    .any(|result| result.call_id == "image-call" && result.is_error)
            );
        }
        let before_reopen = scheduler.conversation(other).unwrap();
        driver.shutdown().unwrap();
        scheduler.shutdown().await.unwrap();

        let reopened = Harness::open_paused(&path, options()).unwrap();
        let after_reopen = reopened.conversation(other).unwrap();
        let tasks = TaskStore::new(&store).list().unwrap();
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].task.owner(), &TaskOwner::Conversation(owner));
        let expected_task_state = if commits_input {
            TaskState::Succeeded(
                serde_json::to_value(Outcome::Failed(IMAGE_HOST_FAILURE.into())).unwrap(),
            )
        } else {
            TaskState::Failed(IMAGE_HOST_FAILURE.into())
        };
        assert_eq!(tasks[0].task.state(), &expected_task_state);
        for state in [&before_reopen, &after_reopen] {
            assert_eq!(state.submissions.len(), usize::from(commits_input));
            if let Some(input) = state.submissions.first() {
                assert_eq!(input.request_id.as_deref(), Some("image-from-tool"));
                let blocks = input.input_blocks.as_ref().unwrap();
                let binding = input.input_entry.as_ref().unwrap();
                assert_eq!(blocks.blocks[0]["data"], "bmV3");
                assert_eq!(binding.message_id, blocks.message_id);
                assert_eq!(binding.entry.kind, "app.host-image");
                assert_eq!(binding.entry.data, Some(json!(null)));
            }
        }
    }
}

struct ImageHostChild;

#[async_trait]
impl pi_rs_core::Tool for ImageHostChild {
    fn spec(&self) -> pi_rs_core::ToolSpec {
        pi_rs_core::ToolSpec {
            name: "image_host_child".into(),
            description: String::new(),
            parameters: json!({"type":"object"}),
        }
    }

    async fn invoke(&self, _: Value, _: pi_rs_core::ToolContext) -> Outcome {
        unreachable!()
    }
}

#[async_trait]
impl pi_rs_durable::async_task_tool::DurableAsyncTool for ImageHostChild {
    async fn execute_durable(
        &self,
        _: Value,
        _: pi_rs_core::ToolContext,
        _: pi_rs_durable::async_task_tool::DurableToolResume,
        _: &dyn pi_rs_durable::async_task_tool::DurableTaskHost,
    ) -> Result<pi_rs_durable::async_task_tool::DurableToolStep, String> {
        Ok(pi_rs_durable::async_task_tool::DurableToolStep::Complete(
            Outcome::Succeeded("child completed".into()),
        ))
    }
}

#[tokio::test]
async fn checkpointable_tool_image_admission_distinguishes_child_reads_from_writes() {
    use pi_rs_durable::async_task_tool::{
        ReplaySafeAuthorization, register_conversation_replay_safe_durable_tool,
    };
    use pi_rs_durable::runtime::Scheduler;
    use pi_rs_durable::task::{TaskOwner, TaskState, scheduler::Registry};
    use pi_rs_durable::task_store::TaskStore;

    for (completion, expect_image) in [
        (ImageHostCompletion::WithChild { image_first: true }, true),
        (ImageHostCompletion::WithChild { image_first: false }, false),
        (
            ImageHostCompletion::AfterChildWake {
                start_new_child: false,
            },
            true,
        ),
        (
            ImageHostCompletion::AfterChildWake {
                start_new_child: true,
            },
            false,
        ),
    ] {
        let resumed = matches!(completion, ImageHostCompletion::AfterChildWake { .. });
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let processor = Arc::new(Processor::default());
        let mut registry = Registry::default();
        let child = register_conversation_replay_safe_durable_tool(
            &mut registry,
            Arc::new(ImageHostChild),
            "image-host-child-v1",
            1,
            vec![],
            ReplaySafeAuthorization::host_attests_replay_safe(),
        )
        .unwrap();
        let mut opts = options();
        opts.tools.push(child.register());
        let parent = register_conversation_replay_safe_durable_tool(
            &mut registry,
            Arc::new(ImageHostTool {
                admission: Arc::new(UserImageAdmission::new(processor.clone())),
                completion,
                target: Arc::default(),
                entered: Arc::default(),
            }),
            "image-host-v1",
            1,
            vec![child],
            ReplaySafeAuthorization::host_attests_replay_safe(),
        )
        .unwrap();
        opts.tools.push(parent.register());
        let adapter = Arc::new(ImageHostAdapter {
            calls: 0.into(),
            inner: Adapter::default(),
        });
        let mut scheduler =
            Scheduler::open_with_provider_adapter(&path, opts, Default::default(), adapter)
                .unwrap();
        let driver = scheduler.start_tasks(registry).unwrap();
        let owner = scheduler.create_conversation(config("first")).unwrap();
        scheduler.select_provider_adapter(owner, true).unwrap();

        scheduler.submit(owner, None, "start".into()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(15), scheduler.wait(owner))
            .await
            .expect("tool must settle")
            .unwrap();
        driver.shutdown().unwrap();
        scheduler.shutdown().await.unwrap();

        let reopened = Harness::open_paused(&path, options()).unwrap();
        let state = reopened.conversation(owner).unwrap();
        let inputs: Vec<_> = state
            .submissions
            .iter()
            .filter(|input| input.request_id.as_deref() == Some("image-from-tool"))
            .collect();
        let store = durable_store::Store::open(&path).unwrap();
        let tasks = TaskStore::new(&store).list().unwrap();
        let parent = tasks
            .iter()
            .find(|record| record.task.owner() == &TaskOwner::Conversation(owner))
            .expect("parent task must be recorded");
        if expect_image {
            assert_eq!(processor.0.lock().unwrap().as_slice(), &[12]);
            assert_eq!(inputs.len(), 1);
            let blocks = inputs[0].input_blocks.as_ref().unwrap();
            let binding = inputs[0].input_entry.as_ref().unwrap();
            assert_eq!(blocks.blocks[0]["data"], "bmV3");
            assert_eq!(binding.message_id, blocks.message_id);
            assert_eq!(binding.entry.kind, "app.host-image");
            assert_eq!(binding.entry.data, Some(json!(null)));
            assert_eq!(
                parent.task.state(),
                &TaskState::Succeeded(
                    serde_json::to_value(Outcome::Succeeded("staged".into())).unwrap()
                )
            );
        } else {
            assert!(processor.0.lock().unwrap().is_empty());
            assert!(inputs.is_empty());
            assert_eq!(
                parent.task.state(),
                &TaskState::Failed(pi_rs_durable::document::Error::ReadAfterWrite.to_string())
            );
        }

        if expect_image || resumed {
            assert_eq!(tasks.len(), 2);
            let child = tasks
                .iter()
                .find(|record| record.task.owner() == &TaskOwner::Task(parent.task.id()))
                .expect("the original child must be persisted");
            assert_eq!(
                child.task.state(),
                &TaskState::Succeeded(
                    serde_json::to_value(Outcome::Succeeded("child completed".into())).unwrap()
                )
            );
        } else {
            assert_eq!(tasks.len(), 1);
        }
    }
}

#[tokio::test]
async fn abort_cancels_checkpointable_tool_image_preparation_and_waiter() {
    use pi_rs_durable::async_task_tool::{
        ReplaySafeAuthorization, register_conversation_replay_safe_durable_tool,
    };
    use pi_rs_durable::runtime::Scheduler;
    use pi_rs_durable::task_scheduler::Registry;
    let dir = tempfile::tempdir().unwrap();
    let (started, receiver) = std::sync::mpsc::channel();
    let (results, observed) = std::sync::mpsc::channel();
    let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut registry = Registry::default();
    let tool = register_conversation_replay_safe_durable_tool(
        &mut registry,
        Arc::new(ImageHostTool {
            admission: Arc::new(UserImageAdmission::new(Arc::new(PendingImageProcessor {
                started,
                dropped: dropped.clone(),
            }))),
            completion: ImageHostCompletion::ObserveAbort(results),
            target: Arc::default(),
            entered: Arc::default(),
        }),
        "image-host-v1",
        1,
        vec![],
        ReplaySafeAuthorization::host_attests_replay_safe(),
    )
    .unwrap();
    let mut opts = options();
    opts.tools.push(tool.register());
    let adapter = Arc::new(ImageHostAdapter {
        calls: 0.into(),
        inner: Adapter::default(),
    });
    let mut scheduler = Scheduler::open_with_provider_adapter(
        dir.path().join("db"),
        opts,
        Default::default(),
        adapter,
    )
    .unwrap();
    let driver = scheduler.start_tasks(registry).unwrap();
    let id = scheduler.create_conversation(config("first")).unwrap();
    scheduler.select_provider_adapter(id, true).unwrap();
    scheduler.submit(id, None, "start".into()).unwrap();
    tokio::task::spawn_blocking(move || receiver.recv_timeout(std::time::Duration::from_secs(15)))
        .await
        .unwrap()
        .unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(15),
        scheduler.abort_and_wait(id),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(dropped.load(std::sync::atomic::Ordering::SeqCst));
    let [preparing, waiting] = observed.try_recv().expect("both admissions must finish");
    assert!(
        preparing.is_err(),
        "in-flight preparation succeeded after abort"
    );
    assert_eq!(waiting, Err("task image admission cancelled".into()));
    assert!(
        !scheduler
            .conversation(id)
            .unwrap()
            .submissions
            .iter()
            .any(|input| { input.request_id.as_deref() == Some("image-from-tool") })
    );
    driver.shutdown().unwrap();
}

struct StagedImageTask {
    admission: Arc<UserImageAdmission>,
    fail: bool,
    profile_after: Option<Arc<MutableProfileAdapter>>,
    target: Option<Uuid>,
    entry: Option<pi_rs_durable::input_entry::InputEntry>,
}

impl pi_rs_durable::task::scheduler::Handler for StagedImageTask {
    fn run(
        &self,
        _: &pi_rs_durable::task::Task,
    ) -> Result<pi_rs_durable::task::scheduler::Step, String> {
        unreachable!()
    }

    fn run_with_documents(
        &self,
        task: &pi_rs_durable::task::Task,
        docs: &mut pi_rs_durable::document::TaskDocuments<'_>,
    ) -> Result<pi_rs_durable::task::scheduler::Step, String> {
        use pi_rs_durable::runtime::{
            AdmissionOptions, SubmissionNotify, submission_settled_signal,
        };
        use pi_rs_durable::task::{Checkpoint, WaitFor, scheduler::Step};
        if task.checkpoint().phase == "wait" {
            return Ok(Step::Succeed(json!(null)));
        }
        let notify = Some(SubmissionNotify {
            task_id: task.id(),
            key: "image-settled".into(),
        });
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| error.to_string())?;
        let staged = runtime.block_on(async {
            for _ in 0..2 {
                let blocks = vec![json!({"type":"text","text":"look"}), image_block()];
                let cancel = CancellationToken::new();
                let result = if let Some(target) = self.target {
                    docs.submit_fitted_user_blocks_to_session_conversation(
                        target,
                        Some("image-request".into()),
                        blocks,
                        &self.admission,
                        AdmissionOptions::default(),
                        notify.clone(),
                        self.entry.clone(),
                        &cancel,
                    )
                    .await
                } else {
                    docs.submit_fitted_user_blocks(
                        Some("image-request".into()),
                        blocks,
                        &self.admission,
                        AdmissionOptions::default(),
                        notify.clone(),
                        self.entry.clone(),
                        &cancel,
                    )
                    .await
                };
                result.map_err(|error| error.to_string())?;
            }
            Ok::<_, String>(())
        });
        if let Err(error) = staged {
            return Ok(Step::Fail(error));
        }
        if let Some(adapter) = &self.profile_after {
            adapter.width.store(25, std::sync::atomic::Ordering::SeqCst);
        }
        let address = pi_rs_durable::document::Address {
            scope: "test".into(),
            name: "image-effect".into(),
            key: "".into(),
        };
        docs.get(&address).map_err(|error| error.to_string())?;
        docs.put(&address, json!({"ok":true}).as_object().unwrap().clone())
            .map_err(|error| error.to_string())?;
        if self.fail {
            return Ok(Step::Fail("rollback image".into()));
        }
        Ok(Step::Wait {
            checkpoint: Checkpoint {
                phase: "wait".into(),
                data: json!(null),
            },
            condition: WaitFor::TypedSleep {
                until_millis: None,
                signals: vec![submission_settled_signal().key("image-settled").unwrap()],
            },
            children: vec![],
        })
    }
}

#[test]
fn task_fitted_images_deduplicate_and_commit_or_rollback_with_documents() {
    use durable_store::Store;
    use pi_rs_durable::document::{Address, Documents};
    use pi_rs_durable::task::{Checkpoint, Task, TaskOwner, TaskState, scheduler::Registry};
    use pi_rs_durable::task_store::TaskStore;
    for fail in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let mut h = Harness::open_paused(&path, options()).unwrap();
        h.install_provider_adapter(Arc::new(Adapter::default()))
            .unwrap();
        let id = h.create_conversation(config("first")).unwrap();
        h.select_provider_adapter(id, true).unwrap();
        let processor = Arc::new(Processor::default());
        let mut registry = Registry::default();
        registry.register(
            "image-stage",
            true,
            StagedImageTask {
                admission: Arc::new(UserImageAdmission::new(processor.clone())),
                fail,
                profile_after: None,
                target: None,
                entry: None,
            },
        );
        let driver = h.start_tasks(registry).unwrap();
        let task = Task::new(
            Uuid::new_v4(),
            TaskOwner::Conversation(id),
            Checkpoint {
                phase: "start".into(),
                data: json!(null),
            },
            3,
        )
        .unwrap()
        .registered("image-stage".into(), true);
        driver.submit(&task).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let store = Store::open(&path).unwrap();
            if let Some(state) = TaskStore::new(&store).load(task.id()).unwrap()
                && matches!(
                    state.task.state(),
                    TaskState::Waiting(_) | TaskState::Failed(_)
                )
            {
                break;
            }
            assert!(std::time::Instant::now() < deadline, "task did not settle");
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let store = Store::open(&path).unwrap();
        let task_state = TaskStore::new(&store).load(task.id()).unwrap().unwrap();
        let state = h.conversation(id).unwrap();
        let address = Address {
            scope: "test".into(),
            name: "image-effect".into(),
            key: "".into(),
        };
        assert_eq!(processor.0.lock().unwrap().as_slice(), &[12]);
        if fail {
            assert!(matches!(task_state.task.state(), TaskState::Failed(_)));
            assert!(state.submissions.is_empty());
            assert!(Documents::new(&store).get(&address).unwrap().is_none());
        } else {
            assert!(matches!(task_state.task.state(), TaskState::Waiting(_)));
            assert_eq!(state.submissions.len(), 1);
            assert_eq!(
                state.submissions[0].input_blocks.as_ref().unwrap().blocks[1]["data"],
                "bmV3"
            );
            assert!(Documents::new(&store).get(&address).unwrap().is_some());
        }
        driver.shutdown().unwrap();
        drop(h);
        let reopened = Harness::open_paused(&path, options()).unwrap();
        assert_eq!(
            reopened.conversation(id).unwrap().submissions.len(),
            usize::from(!fail)
        );
    }
}

#[test]
fn task_fitted_images_fence_profile_changes_before_task_commit() {
    use durable_store::Store;
    use pi_rs_durable::document::{Address, Documents};
    use pi_rs_durable::task::{Checkpoint, Task, TaskOwner, TaskState, scheduler::Registry};
    use pi_rs_durable::task_store::TaskStore;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let adapter = Arc::new(MutableProfileAdapter::new(12));
    h.install_provider_adapter(adapter.clone()).unwrap();
    let id = h.create_conversation(config("first")).unwrap();
    h.select_provider_adapter(id, true).unwrap();
    let processor = Arc::new(Processor::default());
    let mut registry = Registry::default();
    registry.register(
        "image-profile",
        true,
        StagedImageTask {
            admission: Arc::new(UserImageAdmission::new(processor.clone())),
            fail: false,
            profile_after: Some(adapter),
            target: None,
            entry: None,
        },
    );
    let driver = h.start_tasks(registry).unwrap();
    let task = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(id),
        Checkpoint {
            phase: "start".into(),
            data: json!(null),
        },
        3,
    )
    .unwrap()
    .registered("image-profile".into(), true);
    driver.submit(&task).unwrap();
    let store = Store::open(&path).unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let task_state = loop {
        if let Some(state) = TaskStore::new(&store).load(task.id()).unwrap()
            && matches!(
                state.task.state(),
                TaskState::Waiting(_) | TaskState::Failed(_)
            )
        {
            break state.task.state().clone();
        }
        assert!(std::time::Instant::now() < deadline, "task did not settle");
        std::thread::sleep(std::time::Duration::from_millis(10));
    };
    let state = h.conversation(id).unwrap();
    let address = Address {
        scope: "test".into(),
        name: "image-effect".into(),
        key: "".into(),
    };
    let widths = processor.0.lock().unwrap().clone();
    assert_eq!(widths.first(), Some(&12));
    assert!(
        matches!(task_state, TaskState::Waiting(_)),
        "{task_state:?}"
    );
    assert!(
        widths.len() >= 2,
        "the task must reprocess after the profile changes: {widths:?}"
    );
    assert_eq!(
        widths.last(),
        Some(&25),
        "a stale fitted image was committed"
    );
    assert_eq!(state.submissions.len(), 1);
    assert!(Documents::new(&store).get(&address).unwrap().is_some());
    driver.shutdown().unwrap();
}

struct ProfileChangingImageProcessor {
    adapter: Arc<MutableProfileAdapter>,
    processor: Processor,
    profile_reads: u32,
}

#[async_trait]
impl ImageProcessor for ProfileChangingImageProcessor {
    async fn prepare(
        &self,
        bytes: &[u8],
        mime_type: &str,
        limits: ImageLimits,
    ) -> Result<Option<PreparedImage>, String> {
        use std::sync::atomic::Ordering::SeqCst;
        let output = self.processor.prepare(bytes, mime_type, limits).await?;
        if limits.max_width == 12 {
            self.adapter
                .reads_until_change
                .store(self.profile_reads, SeqCst);
        }
        Ok(output)
    }
}

#[test]
fn task_image_preparation_profile_conflicts_replay_with_the_new_profile() {
    check_task_image_preparation_profile_conflicts(true);
}

#[test]
fn task_image_preparation_profile_conflicts_require_reconciliation_when_unsafe() {
    check_task_image_preparation_profile_conflicts(false);
}

fn check_task_image_preparation_profile_conflicts(replay_safe: bool) {
    use durable_store::Store;
    use pi_rs_durable::document::{Address, Documents};
    use pi_rs_durable::task::{Checkpoint, Task, TaskOwner, TaskState, scheduler::Registry};
    use pi_rs_durable::task_store::TaskStore;

    // The first read follows image processing. The next checks the resulting
    // session transaction before it is staged in the task step.
    for profile_reads in [1, 2] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let mut h = Harness::open_paused(&path, options()).unwrap();
        let adapter = Arc::new(MutableProfileAdapter::new(12));
        h.install_provider_adapter(adapter.clone()).unwrap();
        let id = h.create_conversation(config("first")).unwrap();
        h.select_provider_adapter(id, true).unwrap();
        let processor = Arc::new(ProfileChangingImageProcessor {
            adapter,
            processor: Processor::default(),
            profile_reads,
        });
        let mut registry = Registry::default();
        registry.register(
            "image-profile",
            replay_safe,
            StagedImageTask {
                admission: Arc::new(UserImageAdmission::new(processor.clone())),
                fail: false,
                profile_after: None,
                target: None,
                entry: None,
            },
        );
        let driver = h.start_tasks(registry).unwrap();
        let task = Task::new(
            Uuid::new_v4(),
            TaskOwner::Conversation(id),
            Checkpoint {
                phase: "start".into(),
                data: json!(null),
            },
            3,
        )
        .unwrap()
        .registered("image-profile".into(), replay_safe);
        driver.submit(&task).unwrap();
        let store = Store::open(&path).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let state = loop {
            if let Some(state) = TaskStore::new(&store).load(task.id()).unwrap()
                && matches!(
                    state.task.state(),
                    TaskState::Waiting(_) | TaskState::Failed(_)
                )
            {
                break state.task.state().clone();
            }
            assert!(
                std::time::Instant::now() < deadline,
                "task did not settle after profile read {profile_reads}"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        };
        let submissions = h.conversation(id).unwrap().submissions;
        let address = Address {
            scope: "test".into(),
            name: "image-effect".into(),
            key: "".into(),
        };
        let document = Documents::new(&store).get(&address).unwrap();
        let widths = processor.processor.0.lock().unwrap();
        if replay_safe {
            assert!(matches!(state, TaskState::Waiting(_)), "{state:?}");
            assert_eq!(&*widths, &[12, 25], "profile read {profile_reads}");
            assert_eq!(submissions.len(), 1);
            assert!(document.is_some());
        } else {
            assert!(
                matches!(&state, TaskState::Failed(reason) if reason.contains("execution outcome requires reconciliation")),
                "profile read {profile_reads}: {state:?}"
            );
            assert_eq!(&*widths, &[12]);
            assert!(submissions.is_empty());
            assert!(document.is_none());
        }
        drop(widths);
        driver.shutdown().unwrap();
    }
}

struct CancelledImageTask {
    admission: Arc<UserImageAdmission>,
    cancel: CancellationToken,
    stage_prior_write: bool,
}

#[test]
fn unsafe_task_profile_change_requires_reconciliation_without_image_commit() {
    use durable_store::Store;
    use pi_rs_durable::document::{Address, Documents};
    use pi_rs_durable::task::{Checkpoint, Task, TaskOwner, TaskState, scheduler::Registry};
    use pi_rs_durable::task_store::TaskStore;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let adapter = Arc::new(MutableProfileAdapter::new(12));
    h.install_provider_adapter(adapter.clone()).unwrap();
    let id = h.create_conversation(config("first")).unwrap();
    h.select_provider_adapter(id, true).unwrap();
    let processor = Arc::new(Processor::default());
    let mut registry = Registry::default();
    registry.register(
        "unsafe-image-profile",
        false,
        StagedImageTask {
            admission: Arc::new(UserImageAdmission::new(processor.clone())),
            fail: false,
            profile_after: Some(adapter),
            target: None,
            entry: None,
        },
    );
    let driver = h.start_tasks(registry).unwrap();
    let task = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(id),
        Checkpoint {
            phase: "start".into(),
            data: json!(null),
        },
        3,
    )
    .unwrap()
    .registered("unsafe-image-profile".into(), false);
    driver.submit(&task).unwrap();
    let store = Store::open(&path).unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if let Some(state) = TaskStore::new(&store).load(task.id()).unwrap()
            && matches!(state.task.state(), TaskState::Failed(_))
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "unsafe task did not reach reconciliation"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert_eq!(processor.0.lock().unwrap().as_slice(), &[12]);
    assert!(h.conversation(id).unwrap().submissions.is_empty());
    let address = Address {
        scope: "test".into(),
        name: "image-effect".into(),
        key: "".into(),
    };
    assert!(Documents::new(&store).get(&address).unwrap().is_none());
    driver.shutdown().unwrap();
}

impl pi_rs_durable::task::scheduler::Handler for CancelledImageTask {
    fn run(
        &self,
        _: &pi_rs_durable::task::Task,
    ) -> Result<pi_rs_durable::task::scheduler::Step, String> {
        unreachable!()
    }

    fn run_with_documents(
        &self,
        _: &pi_rs_durable::task::Task,
        docs: &mut pi_rs_durable::document::TaskDocuments<'_>,
    ) -> Result<pi_rs_durable::task::scheduler::Step, String> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| error.to_string())?;
        if self.stage_prior_write {
            docs.submit_write("prior-write".into(), "app.test".into(), None, None)
                .map_err(|error| error.to_string())?;
        }
        let result = runtime.block_on(docs.submit_fitted_user_blocks(
            Some("cancelled-image".into()),
            vec![image_block()],
            &self.admission,
            Default::default(),
            None,
            None,
            &self.cancel,
        ));
        if !matches!(
            &result,
            Err(pi_rs_durable::document::Error::InvalidSessionAdmission(message))
                if message == "image admission interrupted"
        ) {
            return Err(format!(
                "expected interrupted image admission, got {result:?}"
            ));
        }
        let address = pi_rs_durable::document::Address {
            scope: "test".into(),
            name: "after-cancel".into(),
            key: "".into(),
        };
        docs.get(&address).map_err(|error| error.to_string())?;
        docs.put(&address, json!({"ok":true}).as_object().unwrap().clone())
            .map_err(|error| error.to_string())?;
        Ok(pi_rs_durable::task::scheduler::Step::Succeed(json!(null)))
    }
}

#[test]
fn task_cancelled_image_preparation_leaves_no_staged_input() {
    let cancel = CancellationToken::new();
    cancel.cancel();
    check_task_image_cancellation(Adapter::default(), cancel, false, &[]);
}

#[test]
fn task_image_cancelled_in_adapter_validation_leaves_no_staged_input() {
    let cancel = CancellationToken::new();
    let adapter = Adapter {
        cancel_on_image_admission: Some(cancel.clone()),
        ..Default::default()
    };
    check_task_image_cancellation(adapter, cancel, false, &[12]);
}

#[test]
fn task_image_cancelled_in_final_context_check_leaves_no_staged_input() {
    for stage_prior_write in [false, true] {
        let cancel = CancellationToken::new();
        let adapter = Adapter {
            cancel_on_context_validation: Some(cancel.clone()),
            ..Default::default()
        };
        check_task_image_cancellation(adapter, cancel, stage_prior_write, &[12]);
    }
}

fn check_task_image_cancellation(
    adapter: Adapter,
    cancel: CancellationToken,
    stage_prior_write: bool,
    widths: &[u32],
) {
    use durable_store::Store;
    use pi_rs_durable::document::{Address, Documents};
    use pi_rs_durable::task::{Checkpoint, Task, TaskOwner, TaskState, scheduler::Registry};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_provider_adapter(Arc::new(Adapter::default()))
        .unwrap();
    let id = h.create_conversation(config("first")).unwrap();
    h.select_provider_adapter(id, true).unwrap();
    if adapter.cancel_on_context_validation.is_some() {
        // The late context check asks about block support only with block history.
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let token = CancellationToken::new();
                let fit = UserImageAdmission::new(Arc::new(Processor::default()));
                h.submit_fitted_user_blocks(id, None, vec![image_block()], &fit, &token)
                    .await
                    .unwrap();
                h.resume_conversation(id, &token).await.unwrap();
            });
        assert_eq!(h.conversation(id).unwrap().content_blocks.len(), 1);
    }
    let before = h.conversation(id).unwrap();
    h.install_provider_adapter(Arc::new(adapter)).unwrap();
    let processor = Arc::new(Processor::default());
    let mut registry = Registry::default();
    registry.register(
        "cancel-image",
        true,
        CancelledImageTask {
            admission: Arc::new(UserImageAdmission::new(processor.clone())),
            cancel,
            stage_prior_write,
        },
    );
    let mut tasks = h.attach_tasks(registry).unwrap();
    let task = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(id),
        Checkpoint {
            phase: "start".into(),
            data: json!(null),
        },
        3,
    )
    .unwrap()
    .registered("cancel-image".into(), true);
    tasks.submit(&task).unwrap();
    assert!(tasks.tick(0).unwrap());
    let task = tasks.get(task.id()).unwrap().unwrap();
    assert!(
        matches!(task.state(), TaskState::Succeeded(_)),
        "{:?}",
        task.state()
    );
    assert_eq!(processor.0.lock().unwrap().as_slice(), widths);
    let after = h.conversation(id).unwrap();
    assert_eq!(after.content_blocks, before.content_blocks);
    assert_eq!(after.submissions.len(), before.submissions.len());
    assert_eq!(
        after.application_writes.len(),
        before.application_writes.len() + usize::from(stage_prior_write)
    );
    if stage_prior_write {
        assert_eq!(
            after
                .application_writes
                .last()
                .unwrap()
                .request_id
                .as_deref(),
            Some("prior-write")
        );
    }
    let store = Store::open(&path).unwrap();
    let address = Address {
        scope: "test".into(),
        name: "after-cancel".into(),
        key: "".into(),
    };
    assert!(Documents::new(&store).get(&address).unwrap().is_some());
}

struct PendingImageProcessor {
    started: std::sync::mpsc::Sender<()>,
    dropped: Arc<std::sync::atomic::AtomicBool>,
}

struct PreparationDrop(Arc<std::sync::atomic::AtomicBool>);
impl Drop for PreparationDrop {
    fn drop(&mut self) {
        self.0.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

#[async_trait]
impl ImageProcessor for PendingImageProcessor {
    async fn prepare(
        &self,
        _: &[u8],
        _: &str,
        _: ImageLimits,
    ) -> Result<Option<PreparedImage>, String> {
        let _drop_signal = PreparationDrop(self.dropped.clone());
        self.started.send(()).map_err(|error| error.to_string())?;
        std::future::pending::<Result<Option<PreparedImage>, String>>().await
    }
}

struct InFlightCancelledImageTask {
    admission: Arc<UserImageAdmission>,
    cancel: CancellationToken,
}

impl pi_rs_durable::task::scheduler::Handler for InFlightCancelledImageTask {
    fn run(
        &self,
        _: &pi_rs_durable::task::Task,
    ) -> Result<pi_rs_durable::task::scheduler::Step, String> {
        unreachable!()
    }

    fn run_with_documents(
        &self,
        _: &pi_rs_durable::task::Task,
        docs: &mut pi_rs_durable::document::TaskDocuments<'_>,
    ) -> Result<pi_rs_durable::task::scheduler::Step, String> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| error.to_string())?;
        let result = runtime.block_on(docs.submit_fitted_user_blocks(
            Some("cancel-in-flight".into()),
            vec![image_block()],
            &self.admission,
            Default::default(),
            None,
            None,
            &self.cancel,
        ));
        if result.is_ok() {
            return Err("cancelled image was admitted".into());
        }
        Ok(pi_rs_durable::task::scheduler::Step::Succeed(json!(null)))
    }
}

#[test]
fn task_inflight_image_cancellation_drops_preparation_without_admission() {
    use durable_store::Store;
    use pi_rs_durable::task::{Checkpoint, Task, TaskOwner, TaskState, scheduler::Registry};
    use pi_rs_durable::task_store::TaskStore;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_provider_adapter(Arc::new(Adapter::default()))
        .unwrap();
    let id = h.create_conversation(config("first")).unwrap();
    h.select_provider_adapter(id, true).unwrap();
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let processor = Arc::new(PendingImageProcessor {
        started: started_tx,
        dropped: dropped.clone(),
    });
    let cancel = CancellationToken::new();
    let mut registry = Registry::default();
    registry.register(
        "cancel-in-flight",
        true,
        InFlightCancelledImageTask {
            admission: Arc::new(UserImageAdmission::new(processor)),
            cancel: cancel.clone(),
        },
    );
    let driver = h.start_tasks(registry).unwrap();
    let task = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(id),
        Checkpoint {
            phase: "start".into(),
            data: json!(null),
        },
        3,
    )
    .unwrap()
    .registered("cancel-in-flight".into(), true);
    driver.submit(&task).unwrap();
    started_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .unwrap();
    cancel.cancel();
    let store = Store::open(&path).unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if let Some(state) = TaskStore::new(&store).load(task.id()).unwrap()
            && matches!(
                state.task.state(),
                TaskState::Succeeded(_) | TaskState::Failed(_)
            )
        {
            assert!(
                matches!(state.task.state(), TaskState::Succeeded(_)),
                "{:?}",
                state.task.state()
            );
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "cancelled task did not settle"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert!(dropped.load(std::sync::atomic::Ordering::SeqCst));
    assert!(h.conversation(id).unwrap().submissions.is_empty());
    driver.shutdown().unwrap();
}

struct GatedTaskImageProcessor {
    started: std::sync::mpsc::Sender<()>,
    release: Mutex<std::sync::mpsc::Receiver<()>>,
    calls: std::sync::atomic::AtomicUsize,
}

#[async_trait]
impl ImageProcessor for GatedTaskImageProcessor {
    async fn prepare(
        &self,
        _: &[u8],
        _: &str,
        _: ImageLimits,
    ) -> Result<Option<PreparedImage>, String> {
        if self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            self.started.send(()).map_err(|error| error.to_string())?;
            self.release
                .lock()
                .unwrap()
                .recv_timeout(std::time::Duration::from_secs(10))
                .map_err(|error| error.to_string())?;
        }
        Ok(Some(PreparedImage {
            data: "bmV3".into(),
            mime_type: "image/png".into(),
            resized: None,
            converted_from: None,
        }))
    }
}

#[test]
fn task_fitted_images_replay_atomically_after_concurrent_conversation_write() {
    use durable_store::Store;
    use pi_rs_durable::document::{Address, Documents};
    use pi_rs_durable::task::{Checkpoint, Task, TaskOwner, TaskState, scheduler::Registry};
    use pi_rs_durable::task_store::TaskStore;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_provider_adapter(Arc::new(Adapter::default()))
        .unwrap();
    let id = h.create_conversation(config("first")).unwrap();
    h.select_provider_adapter(id, true).unwrap();
    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let processor = Arc::new(GatedTaskImageProcessor {
        started: started_tx,
        release: Mutex::new(release_rx),
        calls: 0.into(),
    });
    let mut registry = Registry::default();
    registry.register(
        "image-race",
        true,
        StagedImageTask {
            admission: Arc::new(UserImageAdmission::new(processor.clone())),
            fail: false,
            profile_after: None,
            target: None,
            entry: None,
        },
    );
    let driver = h.start_tasks(registry).unwrap();
    let task = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(id),
        Checkpoint {
            phase: "start".into(),
            data: json!(null),
        },
        3,
    )
    .unwrap()
    .registered("image-race".into(), true);
    driver.submit(&task).unwrap();
    started_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .unwrap();
    h.submit_write(id, None, "app.concurrent".into(), None)
        .unwrap();
    let store = Store::open(&path).unwrap();
    let address = Address {
        scope: "test".into(),
        name: "image-effect".into(),
        key: "".into(),
    };
    assert!(h.conversation(id).unwrap().submissions.is_empty());
    assert!(Documents::new(&store).get(&address).unwrap().is_none());
    release_tx.send(()).unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if let Some(state) = TaskStore::new(&store).load(task.id()).unwrap()
            && matches!(
                state.task.state(),
                TaskState::Waiting(_) | TaskState::Failed(_)
            )
        {
            assert!(
                matches!(state.task.state(), TaskState::Waiting(_)),
                "{:?}",
                state.task.state()
            );
            break;
        }
        assert!(std::time::Instant::now() < deadline, "task did not settle");
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    let state = h.conversation(id).unwrap();
    assert!(processor.calls.load(std::sync::atomic::Ordering::SeqCst) >= 2);
    assert_eq!(state.submissions.len(), 1);
    assert_eq!(state.application_writes.len(), 1);
    assert!(Documents::new(&store).get(&address).unwrap().is_some());
    driver.shutdown().unwrap();
}

#[test]
fn cancelled_staged_image_is_not_replayed_after_conversation_conflict() {
    use pi_rs_durable::task::{
        Checkpoint, Task, TaskOwner, TaskState,
        scheduler::{Handler, Registry, Step},
    };
    use pi_rs_durable::task_scheduler::TickReservation;
    use std::sync::atomic::AtomicUsize;

    struct SubmitImage {
        fit: UserImageAdmission,
        first_cancel: CancellationToken,
        calls: Arc<AtomicUsize>,
    }

    impl Handler for SubmitImage {
        fn run(&self, _: &Task) -> Result<Step, String> {
            unreachable!()
        }

        fn run_with_documents(
            &self,
            _: &Task,
            docs: &mut pi_rs_durable::document::TaskDocuments<'_>,
        ) -> Result<Step, String> {
            let cancel = if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                self.first_cancel.clone()
            } else {
                CancellationToken::new()
            };
            tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap()
                .block_on(docs.submit_fitted_user_blocks(
                    Some("image-request".into()),
                    vec![image_block()],
                    &self.fit,
                    Default::default(),
                    None,
                    None,
                    &cancel,
                ))
                .map_err(|error| error.to_string())?;
            let address = tx_address();
            docs.get(&address).unwrap();
            docs.put(
                &address,
                json!({"staged":true}).as_object().unwrap().clone(),
            )
            .unwrap();
            Ok(Step::Succeed(json!(null)))
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let adapter = Arc::new(Adapter::default());
    harness.install_provider_adapter(adapter.clone()).unwrap();
    let id = harness.create_conversation(config("first")).unwrap();
    harness.select_provider_adapter(id, true).unwrap();

    let calls = Arc::new(AtomicUsize::new(0));
    let cancel = CancellationToken::new();
    let mut registry = Registry::default();
    registry.register(
        "image-race",
        true,
        SubmitImage {
            fit: UserImageAdmission::new(Arc::new(Processor::default())),
            first_cancel: cancel.clone(),
            calls: calls.clone(),
        },
    );
    let mut tasks = harness.attach_tasks(registry).unwrap();
    let task = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(id),
        Checkpoint {
            phase: "start".into(),
            data: json!(null),
        },
        3,
    )
    .unwrap()
    .registered("image-race".into(), true);
    tasks.submit(&task).unwrap();
    let TickReservation::Invocation(job) = tasks.reserve_tick(0).unwrap() else {
        panic!("missing image task invocation");
    };
    let completed = job.execute().unwrap();
    harness
        .submit_write(id, None, "app.concurrent".into(), None)
        .unwrap();
    cancel.cancel();
    assert!(tasks.settle_invocation(completed).unwrap());
    tasks.tick(0).unwrap();
    assert!(matches!(
        tasks.get(task.id()).unwrap().unwrap().state(),
        TaskState::Failed(reason) if reason.contains("image admission interrupted")
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(harness.conversation(id).unwrap().submissions.is_empty());
    let store = durable_store::Store::open(&path).unwrap();
    assert!(store.list(b"runtime/task-input-wake/").unwrap().is_empty());
    assert!(
        pi_rs_durable::document::Documents::new(&store)
            .get(&tx_address())
            .unwrap()
            .is_none()
    );
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(harness.resume_conversation(id, &CancellationToken::new()))
        .unwrap();
    assert!(adapter.dispatched.lock().unwrap().is_empty());
}

#[test]
fn task_fitted_images_require_same_session_authority_before_processing() {
    use durable_store::Store;
    use pi_rs_durable::session_membership::SessionMembership;
    use pi_rs_durable::task::{Checkpoint, Task, TaskOwner, TaskState, scheduler::Registry};
    use pi_rs_durable::task_store::TaskStore;
    for authorized in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let mut h = Harness::open_paused(&path, options()).unwrap();
        h.install_provider_adapter(Arc::new(Adapter::default()))
            .unwrap();
        let owner = h.create_conversation(config("first")).unwrap();
        let target = h.create_conversation(config("first")).unwrap();
        h.select_provider_adapter(owner, true).unwrap();
        h.select_provider_adapter(target, true).unwrap();
        let store = Store::open(&path).unwrap();
        let membership = SessionMembership::new(&store);
        let session = membership.create().unwrap();
        membership.enroll(session, owner).unwrap();
        if authorized {
            membership.enroll(session, target).unwrap();
        }
        let processor = Arc::new(Processor::default());
        let mut registry = Registry::default();
        registry.register(
            "image-cross",
            true,
            StagedImageTask {
                admission: Arc::new(UserImageAdmission::new(processor.clone())),
                fail: false,
                profile_after: None,
                target: Some(target),
                entry: None,
            },
        );
        let driver = h.start_tasks(registry).unwrap();
        let task = Task::new(
            Uuid::new_v4(),
            TaskOwner::Conversation(owner),
            Checkpoint {
                phase: "start".into(),
                data: json!(null),
            },
            3,
        )
        .unwrap()
        .registered("image-cross".into(), true);
        driver.submit(&task).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let task_state = loop {
            if let Some(state) = TaskStore::new(&store).load(task.id()).unwrap()
                && matches!(
                    state.task.state(),
                    TaskState::Waiting(_) | TaskState::Failed(_)
                )
            {
                break state.task.state().clone();
            }
            assert!(
                std::time::Instant::now() < deadline,
                "task did not settle (authorized={authorized}): {:?}",
                TaskStore::new(&store)
                    .load(task.id())
                    .unwrap()
                    .map(|state| state.task.state().clone())
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        };
        assert!(h.conversation(owner).unwrap().submissions.is_empty());
        let inputs = h.conversation(target).unwrap().submissions;
        if authorized {
            assert!(
                matches!(task_state, TaskState::Waiting(_)),
                "{task_state:?}"
            );
            assert_eq!(inputs.len(), 1);
            assert_eq!(processor.0.lock().unwrap().as_slice(), &[12]);
        } else {
            assert!(matches!(task_state, TaskState::Failed(_)), "{task_state:?}");
            assert!(inputs.is_empty());
            assert!(processor.0.lock().unwrap().is_empty());
        }
        driver.shutdown().unwrap();
    }
}

#[tokio::test]
async fn task_fitted_image_notification_is_delivered_after_reopen_and_settlement() {
    use durable_store::Store;
    use pi_rs_durable::runtime::submission_settled_signal;
    use pi_rs_durable::task::{Checkpoint, Task, TaskOwner, TaskState, scheduler::Registry};
    use pi_rs_durable::task_store::TaskStore;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let adapter = Arc::new(Adapter::default());
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_provider_adapter(adapter.clone()).unwrap();
    let id = h.create_conversation(config("first")).unwrap();
    h.select_provider_adapter(id, true).unwrap();
    let processor = Arc::new(Processor::default());
    let mut registry = Registry::default();
    registry.register(
        "image-notify",
        true,
        StagedImageTask {
            admission: Arc::new(UserImageAdmission::new(processor.clone())),
            fail: false,
            profile_after: None,
            target: None,
            entry: Some(pi_rs_durable::input_entry::InputEntry {
                kind: "app.image".into(),
                data: Some(json!({"source":"task"})),
            }),
        },
    );
    let driver = h.start_tasks(registry).unwrap();
    let task = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(id),
        Checkpoint {
            phase: "start".into(),
            data: json!(null),
        },
        3,
    )
    .unwrap()
    .registered("image-notify".into(), true);
    driver.submit(&task).unwrap();
    let store = Store::open(&path).unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if let Some(state) = TaskStore::new(&store).load(task.id()).unwrap()
            && matches!(state.task.state(), TaskState::Waiting(_))
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "task did not reach notification wait"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    let staged = h.conversation(id).unwrap();
    let input = &staged.submissions[0];
    let input_id = input.id;
    let entry = input.input_entry.as_ref().unwrap();
    assert_eq!(entry.entry.kind, "app.image");
    assert_eq!(entry.entry.data, Some(json!({"source":"task"})));
    assert_eq!(
        entry.message_id,
        input.input_blocks.as_ref().unwrap().message_id
    );
    let message_id = entry.message_id;
    assert!(
        TaskStore::new(&store)
            .read_typed_signal(task.id(), &submission_settled_signal(), "image-settled")
            .unwrap()
            .is_none()
    );
    driver.shutdown().unwrap();
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_provider_adapter(adapter).unwrap();
    let reopened = h.conversation(id).unwrap();
    assert_eq!(
        reopened.submissions[0]
            .input_entry
            .as_ref()
            .unwrap()
            .message_id,
        message_id
    );
    assert_eq!(
        reopened.submissions[0]
            .input_blocks
            .as_ref()
            .unwrap()
            .message_id,
        message_id
    );
    let mut registry = Registry::default();
    registry.register(
        "image-notify",
        true,
        StagedImageTask {
            admission: Arc::new(UserImageAdmission::new(processor.clone())),
            fail: false,
            profile_after: None,
            target: None,
            entry: None,
        },
    );
    let driver = h.start_tasks(registry).unwrap();
    h.resume_conversation(id, &CancellationToken::new())
        .await
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if let Some(state) = TaskStore::new(&store).load(task.id()).unwrap()
            && matches!(state.task.state(), TaskState::Succeeded(_))
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "task was not notified"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    let signal = TaskStore::new(&store)
        .read_typed_signal(task.id(), &submission_settled_signal(), "image-settled")
        .unwrap()
        .unwrap();
    assert_eq!(signal["id"], input_id.to_string());
    assert_eq!(processor.0.lock().unwrap().as_slice(), &[12]);
    driver.shutdown().unwrap();
}

#[cfg(unix)]
struct KillStagedImageTask(StagedImageTask);

#[cfg(unix)]
impl pi_rs_durable::task::scheduler::Handler for KillStagedImageTask {
    fn run(
        &self,
        _: &pi_rs_durable::task::Task,
    ) -> Result<pi_rs_durable::task::scheduler::Step, String> {
        unreachable!()
    }

    fn run_with_documents(
        &self,
        task: &pi_rs_durable::task::Task,
        docs: &mut pi_rs_durable::document::TaskDocuments<'_>,
    ) -> Result<pi_rs_durable::task::scheduler::Step, String> {
        use std::io::Write;
        let _step =
            pi_rs_durable::task::scheduler::Handler::run_with_documents(&self.0, task, docs)?;
        println!("TASK_IMAGE_STAGED");
        std::io::stdout()
            .flush()
            .map_err(|error| error.to_string())?;
        loop {
            std::thread::park();
        }
    }
}

#[cfg(unix)]
#[test]
fn task_image_kill_worker() {
    use pi_rs_durable::task::{Checkpoint, Task, TaskOwner, scheduler::Registry};
    let Ok(path) = std::env::var("PI_TASK_IMAGE_KILL_DB") else {
        return;
    };
    let conversation =
        Uuid::parse_str(&std::env::var("PI_TASK_IMAGE_KILL_CONVERSATION").unwrap()).unwrap();
    let mut h = Harness::open_paused(path, options()).unwrap();
    h.install_provider_adapter(Arc::new(Adapter::default()))
        .unwrap();
    let mut registry = Registry::default();
    registry.register(
        "task-image-kill",
        true,
        KillStagedImageTask(StagedImageTask {
            admission: Arc::new(UserImageAdmission::new(Arc::new(Processor::default()))),
            fail: false,
            profile_after: None,
            target: None,
            entry: None,
        }),
    );
    let driver = h.start_tasks(registry).unwrap();
    let task = Task::new(
        Uuid::from_u128(93443),
        TaskOwner::Conversation(conversation),
        Checkpoint {
            phase: "start".into(),
            data: json!(null),
        },
        3,
    )
    .unwrap()
    .registered("task-image-kill".into(), true);
    driver.submit(&task).unwrap();
    loop {
        std::thread::park();
    }
}

#[cfg(unix)]
#[test]
fn killed_staged_task_image_replays_once_after_reopen() {
    use durable_store::Store;
    use pi_rs_durable::document::{Address, Documents};
    use pi_rs_durable::task::{TaskState, scheduler::Registry};
    use pi_rs_durable::task_store::TaskStore;
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};
    struct KillOnDrop(std::process::Child);
    impl Drop for KillOnDrop {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_provider_adapter(Arc::new(Adapter::default()))
        .unwrap();
    let id = h.create_conversation(config("first")).unwrap();
    h.select_provider_adapter(id, true).unwrap();
    drop(h);
    let mut child = KillOnDrop(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "task_image_kill_worker", "--nocapture"])
            .env("PI_TASK_IMAGE_KILL_DB", &path)
            .env("PI_TASK_IMAGE_KILL_CONVERSATION", id.to_string())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    );
    let output = child.0.stdout.take().unwrap();
    let (sent, received) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if line.contains("TASK_IMAGE_STAGED") {
                let _ = sent.send(());
                break;
            }
        }
    });
    let staged = received.recv_timeout(std::time::Duration::from_secs(30));
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    staged.expect("worker did not stage image admission");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_provider_adapter(Arc::new(Adapter::default()))
        .unwrap();
    let store = Store::open(&path).unwrap();
    let address = Address {
        scope: "test".into(),
        name: "image-effect".into(),
        key: "".into(),
    };
    assert!(h.conversation(id).unwrap().submissions.is_empty());
    assert!(Documents::new(&store).get(&address).unwrap().is_none());
    let processor = Arc::new(Processor::default());
    let mut registry = Registry::default();
    registry.register(
        "task-image-kill",
        true,
        StagedImageTask {
            admission: Arc::new(UserImageAdmission::new(processor.clone())),
            fail: false,
            profile_after: None,
            target: None,
            entry: None,
        },
    );
    let driver = h.start_tasks(registry).unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if let Some(state) = TaskStore::new(&store).load(Uuid::from_u128(93443)).unwrap()
            && matches!(
                state.task.state(),
                TaskState::Waiting(_) | TaskState::Failed(_)
            )
        {
            assert!(
                matches!(state.task.state(), TaskState::Waiting(_)),
                "{:?}",
                state.task.state()
            );
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "recovered task did not settle"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert_eq!(h.conversation(id).unwrap().submissions.len(), 1);
    assert!(Documents::new(&store).get(&address).unwrap().is_some());
    assert_eq!(processor.0.lock().unwrap().as_slice(), &[12]);
    driver.shutdown().unwrap();
}

#[tokio::test]
async fn busy_fitted_inputs_queue_dedupe_and_survive_reopen() {
    use pi_rs_durable::runtime::{AdmissionOptions, InputMode, Scheduler};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let adapter = Arc::new(GatedAdapter::new());
    let mut s = Scheduler::open_with_provider_adapter(
        &path,
        options(),
        Default::default(),
        adapter.clone(),
    )
    .unwrap();
    let id = s.create_conversation(config("first")).unwrap();
    s.select_provider_adapter(id, true).unwrap();
    s.submit(id, None, "start".into()).unwrap();
    adapter.started.acquire().await.unwrap().forget();
    let proc = Arc::new(Processor::default());
    let fit = UserImageAdmission::new(proc.clone());
    let steer = s
        .submit_fitted_user_blocks_with_options(
            id,
            Some("steer".into()),
            vec![json!({"type":"text","text":"steer"}), image_block()],
            &fit,
            AdmissionOptions {
                mode: InputMode::Steer,
                ..Default::default()
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    let duplicate = s
        .submit_fitted_user_blocks_with_options(
            id,
            Some("steer".into()),
            vec![image_block()],
            &fit,
            AdmissionOptions::default(),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(steer, duplicate);
    s.submit_fitted_user_blocks(
        id,
        Some("follow".into()),
        vec![json!({"type":"text","text":"follow"}), image_block()],
        &fit,
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(proc.0.lock().unwrap().len(), 2);
    assert_eq!(
        s.conversation(id)
            .unwrap()
            .submissions
            .iter()
            .filter(|x| matches!(x.status, pi_rs_durable::runtime::Status::Queued))
            .count(),
        2
    );
    adapter.release.add_permits(1);
    s.wait(id).await.unwrap();
    let state = s.conversation(id).unwrap();
    let bindings: Vec<_> = state
        .content_blocks
        .values()
        .map(|b| b.blocks[0]["text"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(bindings, ["steer", "follow"]);
    let expected = state.content_blocks.clone();
    s.shutdown().await.unwrap();
    let h = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(h.conversation(id).unwrap().content_blocks, expected);
}

#[tokio::test]
async fn fitted_input_is_admitted_after_the_previous_run_advances() {
    use pi_rs_durable::runtime::{AdmissionOptions, Scheduler, Status};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let adapter = Arc::new(GatedAdapter::new());
    let mut scheduler = Scheduler::open_with_provider_adapter(
        &path,
        options(),
        Default::default(),
        adapter.clone(),
    )
    .unwrap();
    let id = scheduler.create_conversation(config("first")).unwrap();
    scheduler.select_provider_adapter(id, true).unwrap();
    scheduler.submit(id, None, "first run".into()).unwrap();
    adapter.started.acquire().await.unwrap().forget();

    let (ready, started) = std::sync::mpsc::channel();
    let wake = Arc::new(tokio::sync::Notify::new());
    let fit = UserImageAdmission::new(Arc::new(GateProcessor {
        ready: Mutex::new(Some(ready)),
        wake: wake.clone(),
    }));
    let store = durable_store::Store::open(&path).unwrap();
    let conversation_key = format!("runtime/conversation/{id}");
    let cancel = CancellationToken::new();
    let (admitted, ()) = tokio::join!(
        scheduler.submit_fitted_user_blocks_with_options(
            id,
            None,
            vec![image_block()],
            &fit,
            AdmissionOptions::default(),
            &cancel,
        ),
        async {
            tokio::task::spawn_blocking(move || started.recv().unwrap())
                .await
                .unwrap();
            adapter.release.add_permits(1);
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    let entry = store.get(conversation_key.as_bytes()).unwrap().unwrap();
                    let state: Value = serde_json::from_slice(&entry.value).unwrap();
                    if state["phase"] == "Idle" {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            wake.notify_one();
        },
    );
    let admitted = admitted.unwrap().submission_id;
    scheduler.wait(id).await.unwrap();
    let state = scheduler.conversation(id).unwrap();
    assert_eq!(state.submissions.len(), 2);
    assert_eq!(state.submissions[1].id, admitted);
    assert!(matches!(state.submissions[1].status, Status::Done { .. }));
    assert_eq!(state.content_blocks.len(), 1);
    scheduler.shutdown().await.unwrap();
}

struct ContinueFit {
    admission: UserImageAdmission,
    fired: std::sync::atomic::AtomicBool,
}
#[async_trait]
impl pi_rs_durable::extension::Hook for ContinueFit {
    async fn generation(
        &self,
        event: pi_rs_durable::extension::GenerationEvent,
        _: &Value,
        ctx: &pi_rs_durable::extension::Context<'_>,
    ) -> Result<pi_rs_durable::extension::GenerationDecision, String> {
        use pi_rs_durable::extension::{GenerationDecision, GenerationEvent};
        if event == GenerationEvent::OnYield
            && !self.fired.swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            let (blocks, _) = self
                .admission
                .prepare_for_context(&[image_block()], ctx)
                .await?;
            return Ok(GenerationDecision::Continue(json!(blocks)));
        }
        Ok(GenerationDecision::Pass)
    }
}
#[tokio::test]
async fn host_yield_continuation_fits_before_persistence() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let adapter = Arc::new(Adapter::default());
    let proc = Arc::new(Processor::default());
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_provider_adapter(adapter.clone()).unwrap();
    h.install_extension(pi_rs_durable::extension::Extension {
        name: "continue-fit".into(),
        hooks: vec![Arc::new(ContinueFit {
            admission: UserImageAdmission::new(proc.clone()),
            fired: false.into(),
        })],
        ..Default::default()
    })
    .unwrap();
    let id = h.create_conversation(config("second")).unwrap();
    h.select_provider_adapter(id, true).unwrap();
    h.select_extensions(id, vec!["continue-fit".into()])
        .unwrap();
    h.submit_and_run(id, None, "start".into(), &CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(*proc.0.lock().unwrap(), vec![25]);
    let state = h.conversation(id).unwrap();
    assert!(
        state
            .content_blocks
            .values()
            .any(|b| b.blocks[0]["data"] == "bmV3")
    );
    let expected = state.content_blocks;
    drop(h);
    assert_eq!(
        Harness::open_paused(&path, options())
            .unwrap()
            .conversation(id)
            .unwrap()
            .content_blocks,
        expected
    );
}

#[tokio::test]
async fn busy_fitted_reset_precedes_queued_fitted_followup_and_reopens() {
    use pi_rs_durable::runtime::Scheduler;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let adapter = Arc::new(GatedAdapter::new());
    let mut s = Scheduler::open_with_provider_adapter(
        &path,
        options(),
        Default::default(),
        adapter.clone(),
    )
    .unwrap();
    let id = s.create_conversation(config("first")).unwrap();
    s.select_provider_adapter(id, true).unwrap();
    s.submit(id, None, "start".into()).unwrap();
    adapter.started.acquire().await.unwrap().forget();
    let fit = UserImageAdmission::new(Arc::new(Processor::default()));
    let reset = s
        .reset_with_fitted_blocks(
            id,
            Some("reset-key".into()),
            Some("handoff".into()),
            vec![vec![json!({"type":"text","text":"reset"}), image_block()]],
            &fit,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    let reset_ids = reset.1.clone();
    assert_eq!(
        s.reset_with_fitted_blocks(
            id,
            Some("reset-key".into()),
            None,
            vec![vec![image_block()]],
            &fit,
            &CancellationToken::new()
        )
        .await
        .unwrap(),
        reset
    );
    s.submit_fitted_user_blocks(
        id,
        Some("after".into()),
        vec![json!({"type":"text","text":"after"}), image_block()],
        &fit,
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    adapter.release.add_permits(1);
    s.wait(id).await.unwrap();
    let c = s.conversation(id).unwrap();
    let bindings: Vec<_> = c.content_blocks.values().collect();
    assert_eq!(bindings.len(), 2);
    assert_eq!(bindings[0].message_id, reset_ids[0]);
    assert_eq!(bindings[0].blocks[0]["text"], "reset");
    assert_eq!(bindings[1].blocks[0]["text"], "after");
    let expected = c.content_blocks.clone();
    s.shutdown().await.unwrap();
    let mut h = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(h.conversation(id).unwrap().content_blocks, expected);
    assert_eq!(
        h.reset_with_fitted_blocks(
            id,
            Some("reset-key".into()),
            None,
            vec![vec![image_block()]],
            &fit,
            &CancellationToken::new()
        )
        .await
        .unwrap(),
        reset
    );
}

#[tokio::test]
async fn abort_withdraws_queued_fitted_input_but_retains_fitted_reset() {
    use pi_rs_durable::runtime::{Scheduler, Status};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let adapter = Arc::new(GatedAdapter::new());
    let mut s = Scheduler::open_with_provider_adapter(
        &path,
        options(),
        Default::default(),
        adapter.clone(),
    )
    .unwrap();
    let id = s.create_conversation(config("first")).unwrap();
    s.select_provider_adapter(id, true).unwrap();
    s.submit(id, None, "start".into()).unwrap();
    adapter.started.acquire().await.unwrap().forget();
    let fit = UserImageAdmission::new(Arc::new(Processor::default()));
    let queued = s
        .submit_fitted_user_blocks(
            id,
            Some("queued".into()),
            vec![image_block()],
            &fit,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    let (_, ids, _) = s
        .reset_with_fitted_blocks(
            id,
            Some("reset-key".into()),
            None,
            vec![vec![image_block()]],
            &fit,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    s.abort(id).unwrap();
    s.wait(id).await.unwrap();
    let c = s.conversation(id).unwrap();
    let item = c
        .submissions
        .iter()
        .find(|x| x.id == queued.submission_id)
        .unwrap();
    assert_eq!(
        item.status,
        Status::Unanswered {
            reason: "aborted".into()
        }
    );
    assert!(c.content_blocks.values().any(|b| b.message_id == ids[0]));
    assert!(
        !c.content_blocks
            .values()
            .any(|b| Some(b) == item.input_blocks.as_ref())
    );
    let blocks = c.content_blocks.clone();
    s.shutdown().await.unwrap();
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_provider_adapter(adapter).unwrap();
    let c = h.conversation(id).unwrap();
    assert_eq!(c.content_blocks, blocks);
    assert_eq!(
        h.submit_fitted_user_blocks(
            id,
            Some("queued".into()),
            vec![image_block()],
            &fit,
            &CancellationToken::new()
        )
        .await
        .unwrap(),
        queued
    );
}

#[tokio::test]
async fn queued_fitted_input_survives_scheduler_shutdown_and_recovery() {
    use pi_rs_durable::runtime::{Scheduler, Status};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let adapter = Arc::new(GatedAdapter::new());
    let mut s = Scheduler::open_with_provider_adapter(
        &path,
        options(),
        Default::default(),
        adapter.clone(),
    )
    .unwrap();
    let id = s.create_conversation(config("first")).unwrap();
    s.select_provider_adapter(id, true).unwrap();
    s.submit(id, None, "start".into()).unwrap();
    adapter.started.acquire().await.unwrap().forget();
    let proc = Arc::new(Processor::default());
    let fit = UserImageAdmission::new(proc.clone());
    let queued = s
        .submit_fitted_user_blocks(
            id,
            Some("recover".into()),
            vec![image_block()],
            &fit,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    s.shutdown().await.unwrap();
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_provider_adapter(adapter.clone()).unwrap();
    let state = h.conversation(id).unwrap();
    let q = state
        .submissions
        .iter()
        .find(|x| x.id == queued.submission_id)
        .unwrap();
    assert_eq!(q.status, Status::Queued);
    assert_eq!(q.input_blocks.as_ref().unwrap().blocks[0]["data"], "bmV3");
    assert_eq!(
        h.submit_fitted_user_blocks(
            id,
            Some("recover".into()),
            vec![image_block()],
            &fit,
            &CancellationToken::new()
        )
        .await
        .unwrap(),
        queued
    );
    assert_eq!(proc.0.lock().unwrap().len(), 1);
    h.resume_conversation(id, &CancellationToken::new())
        .await
        .unwrap();
    assert!(
        h.conversation(id)
            .unwrap()
            .content_blocks
            .values()
            .any(|b| b.blocks[0]["data"] == "bmV3")
    );
}

#[tokio::test]
async fn fitted_input_notification_survives_reopen_and_withdrawal() {
    use durable_store::Store;
    use pi_rs_durable::{
        runtime::{AdmissionOptions, SubmissionNotify, WithdrawResult, submission_settled_signal},
        task::{Checkpoint, Task, TaskOwner},
        task_store::{Save, TaskStore},
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let adapter = Arc::new(Adapter::default());
    let processor = Arc::new(Processor::default());
    let fit = UserImageAdmission::new(processor.clone());
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_provider_adapter(adapter.clone()).unwrap();
    let conversation = h.create_conversation(config("first")).unwrap();
    h.select_provider_adapter(conversation, true).unwrap();
    let task = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(conversation),
        Checkpoint {
            phase: "start".into(),
            data: json!(null),
        },
        3,
    )
    .unwrap();
    let store = Store::open(&path).unwrap();
    TaskStore::new(&store).save(&[Save::Create(&task)]).unwrap();
    drop(store);
    h.submit(conversation, None, "active".into()).unwrap();
    let notify = SubmissionNotify {
        task_id: task.id(),
        key: "image".into(),
    };
    let result = h
        .submit_fitted_user_blocks_with_notification(
            conversation,
            Some("image-request".into()),
            vec![image_block()],
            &fit,
            AdmissionOptions::default(),
            notify.clone(),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_provider_adapter(adapter).unwrap();
    assert_eq!(
        h.conversation(conversation)
            .unwrap()
            .submission_notification(result.submission_id),
        Some(&notify)
    );
    let duplicate = h
        .submit_fitted_user_blocks_with_notification(
            conversation,
            Some("image-request".into()),
            vec![image_block()],
            &fit,
            AdmissionOptions::default(),
            SubmissionNotify {
                task_id: Uuid::new_v4(),
                key: "other".into(),
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(duplicate, result);
    assert_eq!(processor.0.lock().unwrap().len(), 1);
    assert_eq!(
        h.withdraw_submission(conversation, result.submission_id)
            .unwrap(),
        WithdrawResult::Aborted
    );
    drop(h);
    let store = Store::open(&path).unwrap();
    let value = TaskStore::new(&store)
        .read_typed_signal(task.id(), &submission_settled_signal(), "image")
        .unwrap()
        .unwrap();
    assert_eq!(value["id"], json!(result.submission_id));
    assert_eq!(value["reason"], "aborted");
}

#[tokio::test]
async fn scheduler_fitted_input_delivers_settlement_notification() {
    use durable_store::Store;
    use pi_rs_durable::{
        runtime::{AdmissionOptions, Scheduler, SubmissionNotify, submission_settled_signal},
        task::{Checkpoint, Task, TaskOwner},
        task_store::{Save, TaskStore},
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let adapter = Arc::new(Adapter::default());
    let mut scheduler =
        Scheduler::open_with_provider_adapter(&path, options(), Default::default(), adapter)
            .unwrap();
    let conversation = scheduler.create_conversation(config("first")).unwrap();
    let owner = scheduler.create_conversation(config("first")).unwrap();
    scheduler
        .select_provider_adapter(conversation, true)
        .unwrap();
    let task = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(owner),
        Checkpoint {
            phase: "start".into(),
            data: json!(null),
        },
        3,
    )
    .unwrap();
    let store = Store::open(&path).unwrap();
    TaskStore::new(&store).save(&[Save::Create(&task)]).unwrap();
    drop(store);
    let fit = UserImageAdmission::new(Arc::new(Processor::default()));
    let submission = scheduler
        .submit_fitted_user_blocks_with_notification(
            conversation,
            None,
            vec![image_block()],
            &fit,
            AdmissionOptions::default(),
            SubmissionNotify {
                task_id: task.id(),
                key: "image".into(),
            },
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    scheduler.wait(conversation).await.unwrap();
    scheduler.shutdown().await.unwrap();
    let store = Store::open(&path).unwrap();
    let value = TaskStore::new(&store)
        .read_typed_signal(task.id(), &submission_settled_signal(), "image")
        .unwrap()
        .unwrap();
    assert_eq!(value["id"], json!(submission.submission_id));
    assert_eq!(value["status"], "done");
}

fn tx_address() -> pi_rs_durable::document::Address {
    pi_rs_durable::document::Address {
        scope: "session".into(),
        name: "fitted".into(),
        key: "".into(),
    }
}

#[tokio::test]
async fn transaction_fits_blocks_with_documents_entries_notification_and_reopen() {
    use durable_store::Store;
    use pi_rs_durable::{
        document::Documents,
        runtime::{AdmissionOptions, SubmissionNotify, submission_settled_signal},
        task::{Checkpoint, Task, TaskOwner},
        task_store::{Save, TaskStore},
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let adapter = Arc::new(Adapter::default());
    let processor = Arc::new(Processor::default());
    let fit = Arc::new(UserImageAdmission::new(processor.clone()));
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_provider_adapter(adapter.clone()).unwrap();
    let c = h.create_conversation(config("first")).unwrap();
    h.select_provider_adapter(c, true).unwrap();
    let task = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(c),
        Checkpoint {
            phase: "start".into(),
            data: json!(null),
        },
        3,
    )
    .unwrap();
    TaskStore::new(&Store::open(&path).unwrap())
        .save(&[Save::Create(&task)])
        .unwrap();
    let task_id = task.id();
    let result = h
        .session_transaction_async(c, move |tx| {
            Box::pin(async move {
                tx.put_document(&tx_address(), json!({"n":1}).as_object().unwrap().clone())?;
                let result = tx
                    .submit_fitted_user_blocks(
                        Some("fitted".into()),
                        vec![json!({"type":"text","text":"look"}), image_block()],
                        &fit,
                        AdmissionOptions::default(),
                        Some(SubmissionNotify {
                            task_id,
                            key: "done".into(),
                        }),
                        &CancellationToken::new(),
                    )
                    .await?;
                tx.append_entry("note", Some(json!("after")))?;
                assert_eq!(tx.document(&tx_address())?.unwrap()["n"], 1);
                Ok(result)
            })
        })
        .await
        .unwrap();
    assert_eq!(*processor.0.lock().unwrap(), vec![12]);
    drop(h);
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_provider_adapter(adapter).unwrap();
    let state = h.conversation(c).unwrap();
    assert_eq!(state.application_writes.len(), 1);
    assert_eq!(
        state.content_blocks.values().next().unwrap().blocks[1]["data"],
        "bmV3"
    );
    assert_eq!(
        Documents::new(&Store::open(&path).unwrap())
            .get(&tx_address())
            .unwrap()
            .unwrap()
            .value["n"],
        1
    );
    h.resume_conversation(c, &CancellationToken::new())
        .await
        .unwrap();
    let store = Store::open(&path).unwrap();
    let signal = TaskStore::new(&store)
        .read_typed_signal(task_id, &submission_settled_signal(), "done")
        .unwrap()
        .unwrap();
    assert_eq!(signal["id"], json!(result.submission_id));
    assert_eq!(signal["status"], "done");
}

#[tokio::test]
async fn transaction_fitted_prompt_keeps_staged_steering_after_its_image() {
    use pi_rs_core::Message;
    use pi_rs_durable::runtime::{AdmissionOptions, InputMode, Scheduler};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let adapter = Arc::new(Adapter::default());
    let mut scheduler =
        Scheduler::open_paused_with_provider_adapter(&path, options(), adapter.clone()).unwrap();
    let id = scheduler.create_conversation(config("first")).unwrap();
    scheduler.select_provider_adapter(id, true).unwrap();
    scheduler
        .stage_input(id, "staged steering".into(), InputMode::Steer)
        .unwrap();

    let fitted = scheduler
        .session_transaction_async(id, |tx| {
            Box::pin(async move {
                tx.submit_fitted_user_blocks(
                    None,
                    vec![json!({"type":"text","text":"image prompt"}), image_block()],
                    &UserImageAdmission::new(Arc::new(Processor::default())),
                    AdmissionOptions::default(),
                    None,
                    &CancellationToken::new(),
                )
                .await
            })
        })
        .await
        .unwrap();
    scheduler.wait(id).await.unwrap();
    scheduler.shutdown().await.unwrap();

    let harness = Harness::open_paused(&path, options()).unwrap();
    let state = harness.conversation(id).unwrap();
    assert_eq!(
        state.messages[0],
        Message::User {
            content: String::new()
        }
    );
    assert_eq!(
        state.messages[1],
        Message::User {
            content: "staged steering".into()
        }
    );
    assert_eq!(state.content_blocks.len(), 1);
    let prompt = &state.content_blocks[&0];
    assert_eq!(prompt.blocks[0]["text"], "image prompt");
    assert_eq!(prompt.blocks[1]["data"], "bmV3");
    let submission = state
        .submissions
        .iter()
        .find(|item| item.id == fitted.submission_id)
        .unwrap();
    assert_eq!(submission.input_blocks.as_ref(), Some(prompt));
    assert!(
        adapter.dispatched.lock().unwrap()[0]
            .to_string()
            .contains("bmV3")
    );
}

#[tokio::test]
async fn transaction_fitted_duplicate_preserves_notes_and_skips_processing() {
    use pi_rs_durable::{document::Error as DError, runtime::AdmissionOptions};
    let dir = tempfile::tempdir().unwrap();
    let processor = Arc::new(Processor::default());
    let fit = Arc::new(UserImageAdmission::new(processor.clone()));
    let mut h = Harness::open_paused(dir.path().join("db"), options()).unwrap();
    h.install_provider_adapter(Arc::new(Adapter::default()))
        .unwrap();
    let c = h.create_conversation(config("first")).unwrap();
    h.select_provider_adapter(c, true).unwrap();
    let first = h
        .submit_fitted_user_blocks(
            c,
            Some("same".into()),
            vec![json!({"type":"image","data":"YmFk","mimeType":"image/png"})],
            &fit,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    let duplicate_fit = fit.clone();
    let duplicate = h
        .session_transaction_async(c, move |tx| {
            Box::pin(async move {
                let result = tx
                    .submit_fitted_user_blocks(
                        Some("same".into()),
                        vec![],
                        &duplicate_fit,
                        AdmissionOptions::default(),
                        None,
                        &CancellationToken::new(),
                    )
                    .await?;
                tx.append_entry("note", None)?;
                assert!(matches!(
                    tx.submit_fitted_user_blocks(
                        Some("same".into()),
                        vec![],
                        &duplicate_fit,
                        AdmissionOptions::default(),
                        None,
                        &CancellationToken::new()
                    )
                    .await,
                    Err(DError::ReadAfterWrite)
                ));
                Ok(result)
            })
        })
        .await
        .unwrap();
    assert_eq!(first, duplicate);
    assert_eq!(processor.0.lock().unwrap().len(), 1);
}

enum FinalImageAdmissionChange {
    Cancel(CancellationToken),
    CancelAndShrink(CancellationToken),
    ShrinkProfile {
        reject: bool,
    },
    LoseBlockSupport {
        reject: bool,
        cancel: Option<CancellationToken>,
    },
    RejectQueuedInput {
        validating: std::sync::mpsc::Sender<()>,
        withdrawn: Mutex<std::sync::mpsc::Receiver<()>>,
    },
}

struct MutableProfileAdapter {
    width: std::sync::atomic::AtomicU32,
    reads_until_change: std::sync::atomic::AtomicU32,
    image_admissions: std::sync::atomic::AtomicUsize,
    block_support: AtomicBool,
    admission_change: Option<(usize, FinalImageAdmissionChange)>,
    #[cfg(feature = "test-hooks")]
    profile_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl MutableProfileAdapter {
    fn new(width: u32) -> Self {
        Self {
            width: width.into(),
            reads_until_change: 0.into(),
            image_admissions: 0.into(),
            block_support: true.into(),
            admission_change: None,
            #[cfg(feature = "test-hooks")]
            profile_hook: Mutex::new(None),
        }
    }
}
#[async_trait]
impl ProviderAdapter for MutableProfileAdapter {
    fn validate_image_admission(&self, request: &ProviderResultRequest) -> Result<(), Error> {
        use std::sync::atomic::Ordering::SeqCst;
        let call = self.image_admissions.fetch_add(1, SeqCst);
        if let Some((change_at, change)) = &self.admission_change
            && call == *change_at
        {
            match change {
                FinalImageAdmissionChange::Cancel(cancel) => cancel.cancel(),
                FinalImageAdmissionChange::CancelAndShrink(cancel) => {
                    self.width.store(6, SeqCst);
                    cancel.cancel();
                    return Err(Error::Config("image fitted to the old profile".into()));
                }
                FinalImageAdmissionChange::ShrinkProfile { reject } => {
                    self.width.store(6, SeqCst);
                    if *reject {
                        return Err(Error::Config("image fitted to the old profile".into()));
                    }
                }
                FinalImageAdmissionChange::LoseBlockSupport { reject, cancel } => {
                    self.block_support.store(false, SeqCst);
                    if let Some(cancel) = cancel {
                        cancel.cancel();
                    }
                    if *reject {
                        return Err(Error::Config(
                            "adapter no longer accepts block input".into(),
                        ));
                    }
                }
                FinalImageAdmissionChange::RejectQueuedInput {
                    validating,
                    withdrawn,
                } => {
                    assert!(request.request.request.request.messages.iter().any(|message| matches!(
                        message,
                        pi_rs_core::Message::User { content } if content == "queued input to withdraw"
                    )));
                    validating.send(()).unwrap();
                    withdrawn
                        .lock()
                        .unwrap()
                        .recv_timeout(std::time::Duration::from_secs(10))
                        .expect("queued input was not withdrawn during validation");
                    return Err(Error::Config(
                        "candidate includes the withdrawn input".into(),
                    ));
                }
            }
        }
        Ok(())
    }

    fn id(&self) -> &str {
        "mutable-profile/v1"
    }
    fn supports_durable_blocks(&self) -> bool {
        self.block_support.load(Ordering::SeqCst)
    }
    fn image_profile(&self, _: &str) -> Option<ModelImageProfile> {
        use std::sync::atomic::Ordering::SeqCst;
        #[cfg(feature = "test-hooks")]
        {
            let hook = self.profile_hook.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        if self
            .reads_until_change
            .fetch_update(SeqCst, SeqCst, |reads| reads.checked_sub(1))
            == Ok(1)
        {
            self.width.store(25, SeqCst);
        }
        Some(ModelImageProfile {
            supports_images: true,
            limits: ImageLimits {
                max_width: self.width.load(SeqCst),
                ..Default::default()
            },
        })
    }
    async fn prepare(&self, _: &ProviderAttempt, _: &ModelRequest) -> Result<Value, Error> {
        Ok(json!({}))
    }
    fn validate(&self, _: &ProviderAttempt, _: &ModelRequest, _: &Value) -> Result<(), Error> {
        Ok(())
    }
    async fn dispatch(
        &self,
        _: &ProviderAttempt,
        _: &ModelRequest,
        _: Value,
    ) -> Result<ModelStream, Error> {
        panic!("unexpected dispatch")
    }
}

#[test]
fn task_image_cancelled_in_final_validation_rolls_back_the_step() {
    check_task_image_settlement(
        FinalImageAdmissionChange::Cancel(CancellationToken::new()),
        true,
        ImageSettlementTiming::FinalValidation,
    );
}

#[test]
fn task_image_profile_changed_in_final_validation_follows_replay_policy() {
    for replay_safe in [true, false] {
        check_task_image_settlement(
            FinalImageAdmissionChange::ShrinkProfile { reject: false },
            replay_safe,
            ImageSettlementTiming::FinalValidation,
        );
    }
}

#[cfg(feature = "test-hooks")]
#[test]
fn task_image_cancelled_while_sqlite_writer_is_busy_rolls_back_the_step() {
    check_task_image_settlement(
        FinalImageAdmissionChange::Cancel(CancellationToken::new()),
        true,
        ImageSettlementTiming::WriterBusy,
    );
}

#[cfg(feature = "test-hooks")]
#[test]
fn task_image_profile_changed_while_sqlite_writer_is_busy_follows_replay_policy() {
    for replay_safe in [true, false] {
        check_task_image_settlement(
            FinalImageAdmissionChange::ShrinkProfile { reject: false },
            replay_safe,
            ImageSettlementTiming::WriterBusy,
        );
    }
}

#[test]
fn task_image_cancellation_takes_precedence_over_profile_change_and_rejection() {
    for timing in [
        ImageSettlementTiming::InitialValidation,
        ImageSettlementTiming::FinalValidation,
    ] {
        check_task_image_settlement(
            FinalImageAdmissionChange::CancelAndShrink(CancellationToken::new()),
            true,
            timing,
        );
    }
}

#[test]
fn task_image_rejected_after_profile_change_follows_replay_policy() {
    for replay_safe in [true, false] {
        for timing in [
            ImageSettlementTiming::InitialValidation,
            ImageSettlementTiming::FinalValidation,
        ] {
            check_task_image_settlement(
                FinalImageAdmissionChange::ShrinkProfile { reject: true },
                replay_safe,
                timing,
            );
        }
    }
}

#[test]
fn task_image_rechecks_block_support_after_provider_validation() {
    for replay_safe in [true, false] {
        for reject in [false, true] {
            for timing in [
                ImageSettlementTiming::InitialValidation,
                ImageSettlementTiming::FinalValidation,
            ] {
                check_task_image_settlement(
                    FinalImageAdmissionChange::LoseBlockSupport {
                        reject,
                        cancel: None,
                    },
                    replay_safe,
                    timing,
                );
            }
        }
    }
}

#[test]
fn task_image_cancellation_precedes_loss_of_block_support() {
    check_task_image_settlement(
        FinalImageAdmissionChange::LoseBlockSupport {
            reject: true,
            cancel: Some(CancellationToken::new()),
        },
        true,
        ImageSettlementTiming::FinalValidation,
    );
}

#[cfg(feature = "test-hooks")]
#[test]
fn task_image_rechecks_block_support_when_retrying_a_busy_writer() {
    check_task_image_settlement(
        FinalImageAdmissionChange::LoseBlockSupport {
            reject: false,
            cancel: None,
        },
        true,
        ImageSettlementTiming::WriterBusy,
    );
}

#[test]
fn task_image_rejection_after_concurrent_withdrawal_follows_replay_policy() {
    use durable_store::Store;
    use pi_rs_durable::{
        document::{Address, Documents},
        runtime::WithdrawResult,
        task::{Checkpoint, Task, TaskOwner, TaskState, scheduler::Registry},
        task_store::TaskStore,
    };
    use std::{
        sync::mpsc,
        time::{Duration, Instant},
    };

    for reject_at in [0, 1] {
        for replay_safe in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("db");
            let (validating, validation_started) = mpsc::channel();
            let (withdrawn, resume_validation) = mpsc::channel();
            let mut adapter = MutableProfileAdapter::new(12);
            adapter.admission_change = Some((
                reject_at,
                FinalImageAdmissionChange::RejectQueuedInput {
                    validating,
                    withdrawn: Mutex::new(resume_validation),
                },
            ));
            let adapter = Arc::new(adapter);
            let mut h = Harness::open_paused(&path, options()).unwrap();
            h.install_provider_adapter(adapter.clone()).unwrap();
            let id = h.create_conversation(config("first")).unwrap();
            h.select_provider_adapter(id, true).unwrap();
            h.submit(id, None, "keep this turn active".into()).unwrap();
            let queued = h
                .submit(id, None, "queued input to withdraw".into())
                .unwrap();

            let processor = Arc::new(Processor::default());
            let mut registry = Registry::default();
            registry.register(
                "image-after-withdrawal",
                replay_safe,
                StagedImageTask {
                    admission: Arc::new(UserImageAdmission::new(processor.clone())),
                    fail: false,
                    profile_after: None,
                    target: None,
                    entry: None,
                },
            );
            let driver = h.start_tasks(registry).unwrap();
            let task = Task::new(
                Uuid::new_v4(),
                TaskOwner::Conversation(id),
                Checkpoint {
                    phase: "start".into(),
                    data: json!(null),
                },
                3,
            )
            .unwrap()
            .registered("image-after-withdrawal".into(), replay_safe);
            driver.submit(&task).unwrap();
            validation_started
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
            let withdrawal = h.withdraw_submission(id, queued);
            withdrawn.send(()).unwrap();
            assert!(matches!(withdrawal.unwrap(), WithdrawResult::Aborted));

            let store = Store::open(&path).unwrap();
            let deadline = Instant::now() + Duration::from_secs(10);
            let state = loop {
                let task = TaskStore::new(&store).load(task.id()).unwrap().unwrap();
                if matches!(
                    task.task.state(),
                    TaskState::Waiting(_) | TaskState::Failed(_)
                ) {
                    break task.task;
                }
                assert!(Instant::now() < deadline, "image task did not settle");
                std::thread::sleep(Duration::from_millis(10));
            };
            let address = Address {
                scope: "test".into(),
                name: "image-effect".into(),
                key: "".into(),
            };
            let document = Documents::new(&store).get(&address).unwrap();
            let conversation = h.conversation(id).unwrap();
            let images = conversation
                .submissions
                .iter()
                .filter(|item| item.input_blocks.is_some());
            let validations = adapter.image_admissions.load(Ordering::SeqCst);
            let widths = processor.0.lock().unwrap().clone();

            if replay_safe {
                assert!(
                    matches!(state.state(), TaskState::Waiting(_)),
                    "{:?}",
                    state.state()
                );
                assert_eq!(images.count(), 1);
                assert!(document.is_some());
                assert_eq!(widths, [12, 12]);
                assert_eq!(validations, reject_at + 3);
            } else {
                assert!(matches!(state.state(), TaskState::Failed(reason)
                    if reason.contains("execution outcome requires reconciliation")));
                assert_eq!(images.count(), 0);
                assert!(document.is_none());
                assert_eq!(widths, [12]);
                assert_eq!(validations, reject_at + 1);
            }
            driver.shutdown().unwrap();
        }
    }
}

#[cfg(feature = "test-hooks")]
#[test]
fn task_image_cancelled_after_sqlite_acquires_writer_rolls_back_the_step() {
    check_task_image_settlement(
        FinalImageAdmissionChange::Cancel(CancellationToken::new()),
        true,
        ImageSettlementTiming::WriterAcquired,
    );
}

#[cfg(feature = "test-hooks")]
#[test]
fn task_image_capability_changes_after_writer_acquisition_follow_replay_policy() {
    for replay_safe in [true, false] {
        for change in [
            FinalImageAdmissionChange::ShrinkProfile { reject: false },
            FinalImageAdmissionChange::LoseBlockSupport {
                reject: false,
                cancel: None,
            },
        ] {
            check_task_image_settlement(change, replay_safe, ImageSettlementTiming::WriterAcquired);
        }
    }
}

#[cfg(feature = "test-hooks")]
#[test]
fn task_image_cancellation_precedes_profile_change_after_writer_acquisition() {
    check_task_image_settlement(
        FinalImageAdmissionChange::CancelAndShrink(CancellationToken::new()),
        true,
        ImageSettlementTiming::WriterAcquired,
    );
}

#[cfg(feature = "test-hooks")]
#[test]
fn task_image_capability_panic_under_writer_lock_rolls_back_and_keeps_store_readable() {
    for (change, cancel_during_failure) in [
        (
            FinalImageAdmissionChange::ShrinkProfile { reject: false },
            false,
        ),
        (
            FinalImageAdmissionChange::Cancel(CancellationToken::new()),
            false,
        ),
        (
            FinalImageAdmissionChange::ShrinkProfile { reject: false },
            true,
        ),
    ] {
        check_task_image_settlement(
            change,
            true,
            ImageSettlementTiming::WriterAcquiredPanic {
                cancel_during_failure,
            },
        );
    }
}

enum ImageSettlementTiming {
    InitialValidation,
    FinalValidation,
    #[cfg(feature = "test-hooks")]
    WriterBusy,
    #[cfg(feature = "test-hooks")]
    WriterAcquired,
    #[cfg(feature = "test-hooks")]
    WriterAcquiredPanic {
        cancel_during_failure: bool,
    },
}

fn check_task_image_settlement(
    change: FinalImageAdmissionChange,
    replay_safe: bool,
    timing: ImageSettlementTiming,
) {
    use durable_store::Store;
    use pi_rs_durable::{
        document::{Documents, TaskDocuments},
        task::{
            Checkpoint, Task, TaskOwner, TaskState,
            scheduler::{Handler, Registry, Step},
        },
    };
    use std::sync::atomic::Ordering::SeqCst;

    struct SubmitImage {
        fit: UserImageAdmission,
        cancel: CancellationToken,
        allow_initial_rejection: bool,
    }

    impl Handler for SubmitImage {
        fn run(&self, _: &Task) -> Result<Step, String> {
            unreachable!()
        }

        fn run_with_documents(
            &self,
            _: &Task,
            docs: &mut TaskDocuments<'_>,
        ) -> Result<Step, String> {
            let result = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(docs.submit_fitted_user_blocks(
                    Some("final-image".into()),
                    vec![image_block()],
                    &self.fit,
                    Default::default(),
                    None,
                    None,
                    &self.cancel,
                ));
            if let Err(error) = result {
                assert!(
                    self.allow_initial_rejection,
                    "initial image validation: {error}"
                );
                return Ok(Step::Fail(error.to_string()));
            }

            let address = tx_address();
            docs.get(&address).unwrap();
            docs.put(
                &address,
                json!({"staged":true}).as_object().unwrap().clone(),
            )
            .unwrap();
            Ok(Step::Succeed(json!(null)))
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let mut adapter = MutableProfileAdapter::new(12);
    let cancel = match &change {
        FinalImageAdmissionChange::Cancel(cancel)
        | FinalImageAdmissionChange::CancelAndShrink(cancel) => cancel.clone(),
        FinalImageAdmissionChange::LoseBlockSupport {
            cancel: Some(cancel),
            ..
        } => cancel.clone(),
        FinalImageAdmissionChange::ShrinkProfile { .. }
        | FinalImageAdmissionChange::LoseBlockSupport { cancel: None, .. } => {
            CancellationToken::new()
        }
        FinalImageAdmissionChange::RejectQueuedInput { .. } => unreachable!(),
    };
    let block_support_changes =
        matches!(change, FinalImageAdmissionChange::LoseBlockSupport { .. });
    let initial_validation = matches!(timing, ImageSettlementTiming::InitialValidation);
    #[cfg(feature = "test-hooks")]
    let panic_under_writer = matches!(timing, ImageSettlementTiming::WriterAcquiredPanic { .. });
    #[cfg(feature = "test-hooks")]
    let cancel_during_failure = matches!(
        timing,
        ImageSettlementTiming::WriterAcquiredPanic {
            cancel_during_failure: true
        }
    );
    let expected_initial_validations = if initial_validation { 1 } else { 2 };
    let writer_change: Option<FinalImageAdmissionChange> = match timing {
        ImageSettlementTiming::InitialValidation | ImageSettlementTiming::FinalValidation => {
            adapter.admission_change = Some((usize::from(!initial_validation), change));
            None
        }
        #[cfg(feature = "test-hooks")]
        _ => Some(change),
    };
    let adapter = Arc::new(adapter);
    h.install_provider_adapter(adapter.clone()).unwrap();
    let id = h.create_conversation(config("first")).unwrap();
    h.select_provider_adapter(id, true).unwrap();
    let before = h.conversation(id).unwrap();

    let processor = Arc::new(Processor::default());
    let mut registry = Registry::default();
    registry.register(
        "final-image",
        replay_safe,
        SubmitImage {
            fit: UserImageAdmission::new(processor.clone()),
            cancel: cancel.clone(),
            allow_initial_rejection: initial_validation,
        },
    );
    let mut tasks = h.attach_tasks(registry).unwrap();
    let task = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(id),
        Checkpoint {
            phase: "start".into(),
            data: json!(null),
        },
        3,
    )
    .unwrap()
    .registered("final-image".into(), replay_safe);
    tasks.submit(&task).unwrap();
    match writer_change {
        None => assert!(tasks.tick(0).unwrap()),
        #[cfg(feature = "test-hooks")]
        Some(change) => {
            use pi_rs_durable::task_scheduler::{
                PendingSettlement, SettlementError, TickReservation, hook_fence_test_hook,
            };

            let TickReservation::Invocation(job) = tasks.reserve_tick(0).unwrap() else {
                panic!("missing image task invocation");
            };
            let completed = job.execute().unwrap();
            let change_adapter = adapter.clone();
            let change_capabilities_or_cancel = move || match change {
                FinalImageAdmissionChange::Cancel(cancel) => cancel.cancel(),
                FinalImageAdmissionChange::CancelAndShrink(cancel) => {
                    change_adapter.width.store(6, SeqCst);
                    cancel.cancel();
                }
                FinalImageAdmissionChange::ShrinkProfile { .. } => {
                    change_adapter.width.store(6, SeqCst);
                }
                FinalImageAdmissionChange::LoseBlockSupport { cancel, .. } => {
                    change_adapter.block_support.store(false, SeqCst);
                    if let Some(cancel) = cancel {
                        cancel.cancel();
                    }
                }
                FinalImageAdmissionChange::RejectQueuedInput { .. } => unreachable!(),
            };
            if matches!(timing, ImageSettlementTiming::WriterAcquired) || panic_under_writer {
                if cancel_during_failure {
                    let cancel = cancel.clone();
                    hook_fence_test_hook::install(task.id(), "failure-settlement", move || {
                        cancel.cancel();
                    });
                }
                let hooked_adapter = adapter.clone();
                let contender = rusqlite::Connection::open(&path).unwrap();
                contender.busy_timeout(std::time::Duration::ZERO).unwrap();
                hook_fence_test_hook::install(task.id(), "settlement-writer-locked", move || {
                    assert!(matches!(
                        contender.execute_batch("BEGIN IMMEDIATE"),
                        Err(rusqlite::Error::SqliteFailure(code, _))
                            if code.code == rusqlite::ErrorCode::DatabaseBusy
                    ));
                    if panic_under_writer {
                        *hooked_adapter.profile_hook.lock().unwrap() = Some(Box::new(move || {
                            change_capabilities_or_cancel();
                            panic!(
                                "capability callback panicked while holding the SQLite writer lock"
                            );
                        }));
                    } else {
                        change_capabilities_or_cancel();
                    }
                });
                assert!(tasks.settle_invocation(completed).unwrap());
            } else {
                let writer_path = path.clone();
                let (locked, writer) = std::sync::mpsc::channel();
                hook_fence_test_hook::install(task.id(), "settlement", move || {
                    let connection = rusqlite::Connection::open(writer_path).unwrap();
                    connection.execute_batch("BEGIN IMMEDIATE").unwrap();
                    assert!(locked.send(connection).is_ok());
                });
                let pending = match tasks.settle_invocation(completed) {
                    Err(SettlementError::PendingPrepared { pending }) => pending,
                    other => panic!("expected a busy prepared settlement: {other:?}"),
                };
                assert!(matches!(&*pending, PendingSettlement::Prepared { .. }));
                assert_eq!(adapter.image_admissions.load(SeqCst), 2);
                let writer = writer.try_recv().unwrap();
                change_capabilities_or_cancel();
                writer.execute_batch("ROLLBACK").unwrap();
                assert!(tasks.try_resume_pending(*pending).unwrap());
            }
        }
        #[cfg(not(feature = "test-hooks"))]
        Some(_) => unreachable!("writer contention requires test hooks"),
    }

    assert_eq!(
        adapter.image_admissions.load(SeqCst),
        expected_initial_validations,
    );
    assert_eq!(processor.0.lock().unwrap().as_slice(), &[12]);
    let after = h.conversation(id).unwrap();
    assert!(after.submissions.is_empty());
    assert_eq!(after.messages, before.messages);
    assert!(after.content_blocks.is_empty());
    let store = Store::open(&path).unwrap();
    let documents = Documents::new(&store);
    assert!(documents.get(&tx_address()).unwrap().is_none());
    assert!(store.list(b"runtime/task-input-wake/").unwrap().is_empty());

    let state = tasks.get(task.id()).unwrap().unwrap();
    #[cfg(feature = "test-hooks")]
    if cancel_during_failure {
        assert!(cancel.is_cancelled());
    }
    #[cfg(feature = "test-hooks")]
    if panic_under_writer && !cancel.is_cancelled() {
        assert!(matches!(
            state.state(),
            TaskState::Failed(reason)
                if reason.contains("image admission capability check panicked")
        ));
        return;
    }
    if cancel.is_cancelled() {
        assert!(
            matches!(state.state(), TaskState::Failed(reason)
                if reason.contains("image admission interrupted")),
            "{:?}",
            state.state()
        );
    } else if replay_safe {
        assert!(matches!(state.state(), TaskState::Ready));
        if block_support_changes {
            adapter.block_support.store(true, SeqCst);
        }
        assert!(tasks.tick(0).unwrap());
        assert!(matches!(
            tasks.get(task.id()).unwrap().unwrap().state(),
            TaskState::Succeeded(_)
        ));
        assert_eq!(
            adapter.image_admissions.load(SeqCst),
            expected_initial_validations + 2,
        );
        let replay_width = if block_support_changes { 12 } else { 6 };
        assert_eq!(processor.0.lock().unwrap().as_slice(), &[12, replay_width]);
        let committed = h.conversation(id).unwrap();
        assert_eq!(committed.submissions.len(), 1);
        assert!(committed.submissions[0].input_blocks.is_some());
        assert!(documents.get(&tx_address()).unwrap().is_some());
    } else {
        assert!(
            matches!(state.state(), TaskState::Failed(reason)
                if reason.contains("execution outcome requires reconciliation")),
            "{:?}",
            state.state()
        );
    }
}

#[tokio::test]
async fn transaction_profile_change_after_fit_rolls_back_entire_candidate() {
    use durable_store::Store;
    use pi_rs_durable::{
        document::{Documents, Error as DError},
        runtime::{AdmissionOptions, Error as RError},
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let adapter = Arc::new(MutableProfileAdapter::new(12));
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_provider_adapter(adapter.clone()).unwrap();
    let c = h.create_conversation(config("first")).unwrap();
    h.select_provider_adapter(c, true).unwrap();
    let fit = UserImageAdmission::new(Arc::new(Processor::default()));
    let result = h
        .session_transaction_async(c, move |tx| {
            Box::pin(async move {
                tx.put_document(&tx_address(), json!({"n":1}).as_object().unwrap().clone())?;
                tx.submit_fitted_user_blocks(
                    None,
                    vec![image_block()],
                    &fit,
                    AdmissionOptions::default(),
                    None,
                    &CancellationToken::new(),
                )
                .await?;
                tx.append_entry("note", None)?;
                adapter.width.store(25, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            })
        })
        .await;
    assert!(matches!(
        result,
        Err(RError::Document(DError::InvalidSessionAdmission(_)))
    ));
    let state = h.conversation(c).unwrap();
    assert!(state.submissions.is_empty() && state.application_writes.is_empty());
    assert!(
        Documents::new(&Store::open(&path).unwrap())
            .get(&tx_address())
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn transaction_abort_race_fences_fitted_input_and_documents() {
    use durable_store::{Check, Expected, Mutation, Store};
    use pi_rs_durable::{
        document::Documents,
        runtime::{AdmissionOptions, Error as RError},
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_provider_adapter(Arc::new(Adapter::default()))
        .unwrap();
    let c = h.create_conversation(config("first")).unwrap();
    h.select_provider_adapter(c, true).unwrap();
    let other = Store::open(&path).unwrap();
    let fit = UserImageAdmission::new(Arc::new(Processor::default()));
    let result = h
        .session_transaction_async(c, move |tx| {
            Box::pin(async move {
                tx.put_document(&tx_address(), json!({"n":1}).as_object().unwrap().clone())?;
                tx.submit_fitted_user_blocks(
                    Some("abort".into()),
                    vec![image_block()],
                    &fit,
                    AdmissionOptions::default(),
                    None,
                    &CancellationToken::new(),
                )
                .await?;
                tx.append_entry("note", None)?;
                let key = format!("runtime/conversation/{c}").into_bytes();
                let entry = other.get(&key)?.unwrap();
                let mut state: Value = serde_json::from_slice(&entry.value)?;
                state["abort_requested"] = json!(true);
                other.commit(
                    &[Check {
                        key: key.clone(),
                        expected: Expected::Version(entry.version),
                    }],
                    &[Mutation::Put {
                        key,
                        value: serde_json::to_vec(&state)?,
                    }],
                )?;
                Ok(())
            })
        })
        .await;
    assert!(matches!(
        result,
        Err(RError::Storage(durable_store::Error::Conflict { .. }))
    ));
    drop(h);
    let h = Harness::open_paused(&path, options()).unwrap();
    let state = h.conversation(c).unwrap();
    assert!(state.submissions.is_empty() && state.application_writes.is_empty());
    assert!(
        Documents::new(&Store::open(&path).unwrap())
            .get(&tx_address())
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn transaction_invalid_blocks_and_cancellation_leave_no_writes() {
    use durable_store::Store;
    use pi_rs_durable::{
        document::Documents,
        runtime::{AdmissionOptions, Error as RError},
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_provider_adapter(Arc::new(Adapter::default()))
        .unwrap();
    let c = h.create_conversation(config("first")).unwrap();
    h.select_provider_adapter(c, true).unwrap();
    for invalid in [true, false] {
        let fit = UserImageAdmission::new(Arc::new(Processor::default()));
        let result = h
            .session_transaction_async(c, move |tx| {
                Box::pin(async move {
                    tx.put_document(&tx_address(), json!({"n":1}).as_object().unwrap().clone())?;
                    let cancel = CancellationToken::new();
                    if !invalid {
                        cancel.cancel();
                    }
                    let blocks = if invalid {
                        vec![json!({"type":"unknown"})]
                    } else {
                        vec![image_block()]
                    };
                    tx.submit_fitted_user_blocks(
                        None,
                        blocks,
                        &fit,
                        AdmissionOptions::default(),
                        None,
                        &cancel,
                    )
                    .await?;
                    Ok(())
                })
            })
            .await;
        assert!(matches!(result, Err(RError::Document(_))));
    }
    assert!(h.conversation(c).unwrap().submissions.is_empty());
    assert!(
        Documents::new(&Store::open(&path).unwrap())
            .get(&tx_address())
            .unwrap()
            .is_none()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn fitted_transaction_kill_fixture() {
    use pi_rs_durable::runtime::AdmissionOptions;
    use std::io::Write;
    let Ok(path) = std::env::var("PI_FITTED_TX_KILL_DB") else {
        return;
    };
    let mut h = Harness::open_paused(path, options()).unwrap();
    h.install_provider_adapter(Arc::new(Adapter::default()))
        .unwrap();
    let c = h.create_conversation(config("first")).unwrap();
    h.select_provider_adapter(c, true).unwrap();
    use pi_rs_durable::{
        runtime::SubmissionNotify,
        task::{Checkpoint, Task, TaskOwner},
        task_store::{Save, TaskStore},
    };
    let task = Task::new(
        Uuid::new_v4(),
        TaskOwner::Conversation(c),
        Checkpoint {
            phase: "start".into(),
            data: json!(null),
        },
        3,
    )
    .unwrap();
    TaskStore::new(
        &durable_store::Store::open(std::env::var("PI_FITTED_TX_KILL_DB").unwrap()).unwrap(),
    )
    .save(&[Save::Create(&task)])
    .unwrap();
    let task_id = task.id();
    let fit = UserImageAdmission::new(Arc::new(Processor::default()));
    let id = h
        .session_transaction_async(c, move |tx| {
            Box::pin(async move {
                tx.put_document(&tx_address(), json!({"n":7}).as_object().unwrap().clone())?;
                let id = tx
                    .submit_fitted_user_blocks(
                        Some("kill".into()),
                        vec![image_block()],
                        &fit,
                        AdmissionOptions::default(),
                        Some(SubmissionNotify {
                            task_id,
                            key: "done".into(),
                        }),
                        &CancellationToken::new(),
                    )
                    .await?
                    .submission_id;
                tx.append_entry("note", None)?;
                Ok(id)
            })
        })
        .await
        .unwrap();
    println!("FITTED_TX_COMMITTED {c} {id} {task_id}");
    std::io::stdout().flush().unwrap();
    loop {
        std::thread::park();
    }
}

#[cfg(unix)]
#[test]
fn fitted_transaction_survives_process_kill() {
    use durable_store::Store;
    use pi_rs_durable::document::Documents;
    use std::{
        io::{BufRead, BufReader},
        process::{Child, Command, Stdio},
        sync::mpsc,
        time::Duration,
    };
    struct KillOnDrop(Child);
    impl Drop for KillOnDrop {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut child = KillOnDrop(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "fitted_transaction_kill_fixture", "--nocapture"])
            .env("PI_FITTED_TX_KILL_DB", &path)
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    );
    let output = child.0.stdout.take().unwrap();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(output).lines() {
            let line = line.unwrap();
            if let Some((_, ids)) = line.split_once("FITTED_TX_COMMITTED ") {
                let _ = tx.send(ids.to_string());
                break;
            }
        }
    });
    let ids = rx.recv_timeout(Duration::from_secs(30)).unwrap();
    let ids = ids
        .split_whitespace()
        .map(|s| Uuid::parse_str(s).unwrap())
        .collect::<Vec<_>>();
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_provider_adapter(Arc::new(Adapter::default()))
        .unwrap();
    let state = h.conversation(ids[0]).unwrap();
    assert_eq!(state.submissions[0].id, ids[1]);
    assert_eq!(
        state.submission_notification(ids[1]).unwrap().task_id,
        ids[2]
    );
    assert_eq!(
        state.content_blocks.values().next().unwrap().blocks[0]["data"],
        "bmV3"
    );
    assert_eq!(state.application_writes.len(), 1);
    assert_eq!(
        Documents::new(&Store::open(&path).unwrap())
            .get(&tx_address())
            .unwrap()
            .unwrap()
            .value["n"],
        7
    );
}

#[tokio::test]
async fn scheduler_async_transaction_fits_and_schedules() {
    use pi_rs_durable::runtime::{AdmissionOptions, Scheduler};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let adapter = Arc::new(Adapter::default());
    let mut scheduler = Scheduler::open_with_provider_adapter(
        &path,
        options(),
        Default::default(),
        adapter.clone(),
    )
    .unwrap();
    let c = scheduler.create_conversation(config("first")).unwrap();
    scheduler.select_provider_adapter(c, true).unwrap();
    let fit = UserImageAdmission::new(Arc::new(Processor::default()));
    scheduler
        .session_transaction_async(c, move |tx| {
            Box::pin(async move {
                tx.put_document(&tx_address(), json!({"n":2}).as_object().unwrap().clone())?;
                tx.submit_fitted_user_blocks(
                    None,
                    vec![image_block()],
                    &fit,
                    AdmissionOptions::default(),
                    None,
                    &CancellationToken::new(),
                )
                .await?;
                tx.append_entry("note", None)?;
                Ok(())
            })
        })
        .await
        .unwrap();
    scheduler.wait(c).await.unwrap();
    assert!(!adapter.dispatched.lock().unwrap().is_empty());
    scheduler.shutdown().await.unwrap();
}

#[tokio::test]
async fn task_input_rejects_unsupported_existing_block_context_before_settlement() {
    use pi_rs_durable::{
        document::{Error as DError, TaskDocuments},
        task::{
            Checkpoint, Task, TaskOwner, TaskState,
            scheduler::{Handler, Registry, Step},
        },
    };
    struct Reject;
    impl Handler for Reject {
        fn run(&self, _: &Task) -> Result<Step, String> {
            unreachable!()
        }
        fn run_with_documents(
            &self,
            _: &Task,
            docs: &mut TaskDocuments<'_>,
        ) -> Result<Step, String> {
            assert!(
                matches!(docs.submit_input("new".into(), "hello".into()), Err(DError::InvalidSessionAdmission(reason)) if reason.contains("unsupported context"))
            );
            Ok(Step::Succeed(json!(null)))
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let adapter = Arc::new(Adapter::default());
    let mut h = Harness::open_paused(&path, options()).unwrap();
    h.install_provider_adapter(adapter).unwrap();
    let id = h.create_conversation(config("first")).unwrap();
    h.select_provider_adapter(id, true).unwrap();
    let fit = UserImageAdmission::new(Arc::new(Processor::default()));
    h.submit_fitted_user_blocks(
        id,
        None,
        vec![json!({"type":"image","data":"aGk=","mimeType":"image/png"})],
        &fit,
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    h.resume_conversation(id, &CancellationToken::new())
        .await
        .unwrap();
    drop(h);
    let h = Harness::open_paused(&path, options()).unwrap();
    let mut registry = Registry::default();
    registry.register("reject", true, Reject);
    let mut tasks = h.attach_tasks(registry).unwrap();
    for _ in 0..2 {
        let task = Task::new(
            Uuid::new_v4(),
            TaskOwner::Conversation(id),
            Checkpoint {
                phase: "start".into(),
                data: json!(null),
            },
            3,
        )
        .unwrap()
        .registered("reject".into(), true);
        tasks.submit(&task).unwrap();
        assert!(tasks.tick(0).unwrap());
        assert!(matches!(
            tasks.get(task.id()).unwrap().unwrap().state(),
            TaskState::Succeeded(_)
        ));
    }
    assert_eq!(h.conversation(id).unwrap().submissions.len(), 1);
}

#[tokio::test]
async fn image_input_entry_keeps_metadata_and_blocks_across_reopen_and_fork() {
    use pi_rs_durable::{input_entry::InputEntry, runtime::AdmissionOptions};
    use std::num::NonZeroUsize;

    for transactional in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let adapter = Arc::new(Adapter::default());
        let fit = Arc::new(UserImageAdmission::new(Arc::new(Processor::default())));
        let mut h = Harness::open_paused(&path, options()).unwrap();
        h.install_provider_adapter(adapter.clone()).unwrap();
        let id = h.create_conversation(config("first")).unwrap();
        h.select_provider_adapter(id, true).unwrap();
        let metadata = InputEntry {
            kind: "app.photo".into(),
            data: Some(json!(null)),
        };
        if transactional {
            let fit = fit.clone();
            let metadata = metadata.clone();
            h.session_transaction_async(id, move |tx| {
                Box::pin(async move {
                    tx.submit_fitted_user_blocks_with_entry(
                        Some("photo".into()),
                        vec![json!({"type":"text","text":"look"}), image_block()],
                        &fit,
                        AdmissionOptions::default(),
                        None,
                        metadata,
                        &CancellationToken::new(),
                    )
                    .await
                })
            })
            .await
            .unwrap();
        } else {
            h.submit_fitted_user_blocks_with_entry(
                id,
                Some("photo".into()),
                vec![json!({"type":"text","text":"look"}), image_block()],
                &fit,
                AdmissionOptions::default(),
                metadata.clone(),
                &CancellationToken::new(),
            )
            .await
            .unwrap();
        }
        let page = h
            .session_messages(
                &h.session_messages_start(id).unwrap(),
                NonZeroUsize::new(32).unwrap(),
            )
            .unwrap();
        let entry = page
            .entries
            .iter()
            .find(|entry| entry.input_entry.is_some())
            .unwrap();
        assert_eq!(entry.input_entry.as_ref(), Some(&metadata));
        assert_eq!(entry.blocks.as_ref().unwrap()[1]["data"], "bmV3");
        let entry_id = entry.history.id;
        drop(h);
        let mut h = Harness::open_paused(&path, options()).unwrap();
        h.install_provider_adapter(adapter.clone()).unwrap();
        h.resume_conversation(id, &CancellationToken::new())
            .await
            .unwrap();
        let fork = h.fork_by_entry_id(id, entry_id).unwrap();
        let page = h
            .session_messages(
                &h.session_messages_start(fork).unwrap(),
                NonZeroUsize::new(32).unwrap(),
            )
            .unwrap();
        let entry = page
            .entries
            .iter()
            .find(|entry| entry.history.id == entry_id)
            .unwrap();
        assert_eq!(entry.input_entry.as_ref(), Some(&metadata));
        assert_eq!(entry.blocks.as_ref().unwrap()[1]["data"], "bmV3");
    }
}

#[tokio::test]
async fn staged_image_entry_survives_reopen_and_is_placed_with_blocks() {
    use pi_rs_durable::{
        input_entry::InputEntry,
        runtime::{InputMode, Scheduler, Status},
    };
    use std::num::NonZeroUsize;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let adapter = Arc::new(Adapter::default());
    let fit = UserImageAdmission::new(Arc::new(Processor::default()));
    let mut scheduler =
        Scheduler::open_paused_with_provider_adapter(&path, options(), adapter.clone()).unwrap();
    let id = scheduler.create_conversation(config("first")).unwrap();
    scheduler.select_provider_adapter(id, true).unwrap();
    let metadata = InputEntry {
        kind: "app.staged-image".into(),
        data: Some(json!(null)),
    };
    let result = scheduler
        .stage_fitted_user_blocks_with_entry(
            id,
            vec![json!({"type":"text","text":"staged image"}), image_block()],
            &fit,
            InputMode::Steer,
            metadata.clone(),
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    let submission = scheduler
        .conversation(id)
        .unwrap()
        .submissions
        .into_iter()
        .find(|item| item.id == result.submission_id)
        .unwrap();
    assert_eq!(submission.status, Status::Queued);
    assert!(!submission.input_entry.unwrap().placed);
    scheduler.shutdown().await.unwrap();
    let mut scheduler =
        Scheduler::open_paused_with_provider_adapter(&path, options(), adapter).unwrap();
    scheduler.submit(id, None, "start".into()).unwrap();
    scheduler.wait(id).await.unwrap();
    let page = scheduler
        .session_messages(
            &scheduler.session_messages_start(id).unwrap(),
            NonZeroUsize::new(32).unwrap(),
        )
        .unwrap();
    let entry = page
        .entries
        .iter()
        .find(|entry| entry.input_entry.as_ref() == Some(&metadata))
        .unwrap();
    assert_eq!(entry.blocks.as_ref().unwrap()[1]["data"], "bmV3");
    scheduler.shutdown().await.unwrap();
}
