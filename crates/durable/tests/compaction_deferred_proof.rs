#![cfg(feature = "experimental-compaction-deferred")]

use async_trait::async_trait;
use futures_util::{StreamExt, stream};
use pi_rs_core::{CancellationToken, Error, Model, ModelEvent, ModelRequest, ModelStream};
use pi_rs_durable::{
    recovery::UncertainPolicy,
    runtime::{
        Config, DeferredCompactionInput, Harness, InputMode, ManualCompactionStatus, Options,
        Scheduler, Status,
    },
};
use std::sync::Arc;
use uuid::Uuid;

struct ModelFixture;
#[async_trait]
impl Model for ModelFixture {
    async fn stream(&self, _: ModelRequest) -> Result<ModelStream, Error> {
        Ok(stream::iter(vec![
            Ok(ModelEvent::Text("answer".into())),
            Ok(ModelEvent::Complete {
                calls: vec![],
                usage: None,
            }),
        ])
        .boxed())
    }
}
fn options() -> Options {
    Options {
        model: Arc::new(ModelFixture),
        tools: vec![],
        restart_limit: 3,
        max_turns: 3,
        uncertain_policy: UncertainPolicy::RequireReconciliation,
    }
}

#[tokio::test]
async fn detached_receipt_survives_applied_and_abort_without_releasing_held_input() {
    for abort in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let mut scheduler = Scheduler::open(&path, options()).unwrap();
        let id = scheduler
            .create_conversation(Config {
                model: "test-route".into(),
                system_prompt: "".into(),
                max_output_tokens: 128,
            })
            .unwrap();
        for message in ["old context", "latest context"] {
            scheduler.submit(id, None, message.into()).unwrap();
            scheduler.wait(id).await.unwrap();
        }
        let held = scheduler
            .stage_input(id, "older unrelated held".into(), InputMode::FollowUp)
            .unwrap();
        scheduler.shutdown().await.unwrap();
        let mut h = Harness::open_paused(&path, options()).unwrap();
        let operation = h
            .request_manual_compaction_with_deferred_fence(id, 0, None, false)
            .unwrap()
            .unwrap();
        let receipt = DeferredCompactionInput {
            id: Uuid::new_v4(),
            conversation: id,
            operation,
            model: "test-route".into(),
            provider_adapter: None,
            host_route: "provider-account-route-v1".into(),
            content: "new deferred text".into(),
            mode: InputMode::FollowUp,
        };
        h.stage_deferred_compaction_input(receipt.clone()).unwrap();
        h.stage_deferred_compaction_input(receipt.clone()).unwrap();
        let mut second = receipt.clone();
        second.id = Uuid::new_v4();
        second.content = "second deferred input".into();
        h.stage_deferred_compaction_input(second.clone()).unwrap();
        let mut ids = vec![receipt.id, second.id];
        if abort {
            for _ in 2..128 {
                let mut next = receipt.clone();
                next.id = Uuid::new_v4();
                h.stage_deferred_compaction_input(next.clone()).unwrap();
                ids.push(next.id);
            }
            let mut overflow = receipt.clone();
            overflow.id = Uuid::new_v4();
            assert!(h.stage_deferred_compaction_input(overflow).is_err());
        }
        assert_eq!(h.deferred_compaction_ids(id, operation).unwrap(), ids);
        assert!(
            h.prove_deferred_compaction_applied(id, operation, &receipt.host_route, &ids)
                .is_err()
        );
        let mut mismatched = receipt.clone();
        mismatched.content.push('!');
        assert!(h.stage_deferred_compaction_input(mismatched).is_err());
        let mut collision = receipt.clone();
        collision.id = held;
        assert!(h.stage_deferred_compaction_input(collision).is_err());
        let mut wrong_route = receipt.clone();
        wrong_route.id = Uuid::new_v4();
        wrong_route.model = "other-route".into();
        assert!(h.stage_deferred_compaction_input(wrong_route).is_err());
        drop(h);
        let mut h = Harness::open_paused(&path, options()).unwrap();
        assert_eq!(
            h.deferred_compaction_input(receipt.id).unwrap(),
            Some(receipt.clone())
        );
        if abort {
            h.request_abort(id).unwrap();
        }
        h.resume(&CancellationToken::new()).await.unwrap();
        let state = h.conversation(id).unwrap();
        assert_eq!(
            *state.manual_compactions[0].status.outcome(),
            if abort {
                ManualCompactionStatus::Aborted
            } else {
                ManualCompactionStatus::Applied
            }
        );
        assert_eq!(
            state
                .submissions
                .iter()
                .find(|input| input.id == held)
                .unwrap()
                .status,
            Status::Queued
        );
        assert!(
            !state.has_runnable_input(),
            "unrelated held work became runnable"
        );
        assert!(!state.submissions.iter().any(|input| input.id == receipt.id));
        assert!(
            !state
                .messages
                .iter()
                .any(|message| format!("{message:?}").contains("new deferred text"))
        );
        assert_eq!(h.deferred_compaction_ids(id, operation).unwrap(), ids);
        let seal = h.deferred_compaction_seal(id, operation).unwrap();
        if abort {
            assert!(seal.is_none());
        } else {
            let seal = seal.unwrap();
            assert!(!seal.foreground_bound);
            assert_eq!(
                seal.receipt_versions
                    .iter()
                    .map(|(id, _)| *id)
                    .collect::<Vec<_>>(),
                ids
            );
            assert_eq!(seal.host_route, receipt.host_route);
        }
        assert!(
            h.prove_deferred_compaction_applied(id, operation, &receipt.host_route, &[held])
                .is_err()
        );
        if abort {
            assert!(
                h.prove_deferred_compaction_applied(id, operation, &receipt.host_route, &ids)
                    .is_err()
            );
        } else {
            assert!(
                h.prove_deferred_compaction_applied(id, operation, "wrong-host", &ids)
                    .is_err()
            );
            assert!(
                h.prove_deferred_compaction_applied(
                    id,
                    operation,
                    &receipt.host_route,
                    &[receipt.id]
                )
                .is_err()
            );
            let proof = h
                .prove_deferred_compaction_applied(id, operation, &receipt.host_route, &ids)
                .unwrap();
            assert_eq!(proof.receipt_versions.len(), 2);
            assert_eq!(proof.receipt_versions[0].0, receipt.id);
            assert_eq!(
                h.prove_deferred_compaction_applied(id, operation, &receipt.host_route, &ids)
                    .unwrap(),
                proof
            );
            assert_eq!(
                h.conversation(id)
                    .unwrap()
                    .submissions
                    .iter()
                    .find(|input| input.id == held)
                    .unwrap()
                    .status,
                Status::Queued
            );
            assert!(!h.conversation(id).unwrap().has_runnable_input());
        }
        // An unknown acknowledgement can be reconciled after settlement.
        h.stage_deferred_compaction_input(receipt.clone()).unwrap();
        let mut late = receipt.clone();
        late.id = Uuid::new_v4();
        assert!(h.stage_deferred_compaction_input(late).is_err());
        drop(h);
        let h = Harness::open_paused(&path, options()).unwrap();
        let reopened_seal = h.deferred_compaction_seal(id, operation).unwrap();
        assert_eq!(reopened_seal.is_some(), !abort);
        if let Some(seal) = reopened_seal {
            assert_eq!(
                seal.receipt_versions
                    .iter()
                    .map(|(id, _)| *id)
                    .collect::<Vec<_>>(),
                ids
            );
        }
        assert_eq!(
            h.deferred_compaction_input(receipt.id).unwrap(),
            Some(receipt)
        );
        assert_eq!(
            h.conversation(id)
                .unwrap()
                .submissions
                .iter()
                .find(|input| input.id == held)
                .unwrap()
                .status,
            Status::Queued
        );
    }
}

// Documents why selectively unholding detached inputs is unsafe with the
// existing queue policy: the next ordinary run also takes old held steering.
#[tokio::test]
async fn ordinary_run_includes_preexisting_held_steering() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut scheduler = Scheduler::open(&path, options()).unwrap();
    let id = scheduler
        .create_conversation(Config {
            model: "test-route".into(),
            system_prompt: "".into(),
            max_output_tokens: 128,
        })
        .unwrap();
    let held = scheduler
        .stage_input(id, "old held steering".into(), InputMode::Steer)
        .unwrap();
    scheduler
        .submit(id, None, "new ordinary input".into())
        .unwrap();
    scheduler.wait(id).await.unwrap();
    scheduler.shutdown().await.unwrap();
    let h = Harness::open_paused(&path, options()).unwrap();
    let state = h.conversation(id).unwrap();
    assert!(matches!(
        state
            .submissions
            .iter()
            .find(|s| s.id == held)
            .unwrap()
            .status,
        Status::Done { .. }
    ));
    assert!(
        state
            .messages
            .iter()
            .any(|m| format!("{m:?}").contains("old held steering"))
    );
}

#[tokio::test]
async fn corrupt_receipt_prevents_applied_and_seal() {
    use durable_store::{Check, Expected, Mutation, Store};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut scheduler = Scheduler::open(&path, options()).unwrap();
    let id = scheduler
        .create_conversation(Config {
            model: "test-route".into(),
            system_prompt: "".into(),
            max_output_tokens: 128,
        })
        .unwrap();
    for message in ["old context", "latest context"] {
        scheduler.submit(id, None, message.into()).unwrap();
        scheduler.wait(id).await.unwrap();
    }
    scheduler.shutdown().await.unwrap();
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let operation = h
        .request_manual_compaction_with_deferred_fence(id, 0, None, false)
        .unwrap()
        .unwrap();
    let receipt = DeferredCompactionInput {
        id: Uuid::new_v4(),
        conversation: id,
        operation,
        model: "test-route".into(),
        provider_adapter: None,
        host_route: "route".into(),
        content: "deferred".into(),
        mode: InputMode::FollowUp,
    };
    h.stage_deferred_compaction_input(receipt.clone()).unwrap();
    let store = Store::open(&path).unwrap();
    let key = format!("runtime/deferred-compaction-input/v1/{}", receipt.id).into_bytes();
    let entry = store.get(&key).unwrap().unwrap();
    let mut altered = receipt.clone();
    altered.operation = Uuid::new_v4();
    store
        .commit(
            &[Check {
                key: key.clone(),
                expected: Expected::Version(entry.version),
            }],
            &[Mutation::Put {
                key,
                value: serde_json::to_vec(&altered).unwrap(),
            }],
        )
        .unwrap();
    drop(store);
    assert!(h.resume(&CancellationToken::new()).await.is_err());
    drop(h);
    let h = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(
        *h.conversation(id).unwrap().manual_compactions[0]
            .status
            .outcome(),
        ManualCompactionStatus::Running
    );
    assert!(h.deferred_compaction_seal(id, operation).unwrap().is_none());
}

// A selective run must not inherit the ordinary answer boundary's global
// release of an unrelated held follow-up, including after reopening.
#[tokio::test]
async fn ordinary_answer_releases_preexisting_held_followup() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut scheduler = Scheduler::open(&path, options()).unwrap();
    let id = scheduler
        .create_conversation(Config {
            model: "test-route".into(),
            system_prompt: "".into(),
            max_output_tokens: 128,
        })
        .unwrap();
    let held = scheduler
        .stage_input(id, "old held follow-up".into(), InputMode::FollowUp)
        .unwrap();
    scheduler
        .submit(id, None, "new ordinary input".into())
        .unwrap();
    scheduler.wait(id).await.unwrap();
    scheduler.shutdown().await.unwrap();
    let h = Harness::open_paused(&path, options()).unwrap();
    let state = h.conversation(id).unwrap();
    assert!(matches!(
        state
            .submissions
            .iter()
            .find(|s| s.id == held)
            .unwrap()
            .status,
        Status::Done { .. }
    ));
    assert!(
        state
            .messages
            .iter()
            .any(|m| format!("{m:?}").contains("old held follow-up"))
    );
}

#[derive(Default)]
struct ForegroundAdapter {
    dispatches: std::sync::atomic::AtomicUsize,
    before_dispatch: Option<std::path::PathBuf>,
    profile: Option<pi_rs_durable::images::ModelImageProfile>,
    reject_image_admission: bool,
    prepared_blocks: std::sync::Mutex<Vec<Vec<serde_json::Value>>>,
}
#[async_trait]
impl pi_rs_durable::model::ProviderAdapter for ForegroundAdapter {
    fn supports_durable_blocks(&self) -> bool {
        true
    }

    fn id(&self) -> &str {
        "fixture-provider-v1"
    }

    fn image_profile(&self, _: &str) -> Option<pi_rs_durable::images::ModelImageProfile> {
        self.profile
    }

    fn validate_image_admission(
        &self,
        request: &pi_rs_durable::model::ProviderResultRequest,
    ) -> Result<(), Error> {
        assert!(
            request
                .request
                .request
                .blocks
                .values()
                .any(|block| { block.blocks.iter().any(|item| item["type"] == "image") })
        );
        if self.reject_image_admission {
            return Err(Error::Config("fixture refuses images".into()));
        }
        Ok(())
    }

    async fn prepare_durable(
        &self,
        _: &pi_rs_durable::model::ProviderAttempt,
        request: &pi_rs_durable::model::DurableRequest,
    ) -> Result<serde_json::Value, Error> {
        self.prepared_blocks.lock().unwrap().extend(
            request
                .blocks
                .values()
                .map(|binding| binding.blocks.clone()),
        );
        Ok(serde_json::json!({}))
    }

    fn validate_durable(
        &self,
        _: &pi_rs_durable::model::ProviderAttempt,
        _: &pi_rs_durable::model::DurableRequest,
        _: &serde_json::Value,
    ) -> Result<(), Error> {
        Ok(())
    }

    async fn prepare(
        &self,
        _: &pi_rs_durable::model::ProviderAttempt,
        _: &ModelRequest,
    ) -> Result<serde_json::Value, Error> {
        Ok(serde_json::json!({}))
    }

    fn validate(
        &self,
        _: &pi_rs_durable::model::ProviderAttempt,
        _: &ModelRequest,
        _: &serde_json::Value,
    ) -> Result<(), Error> {
        Ok(())
    }

    async fn dispatch(
        &self,
        _: &pi_rs_durable::model::ProviderAttempt,
        model_request: &ModelRequest,
        _: serde_json::Value,
    ) -> Result<ModelStream, Error> {
        self.dispatches
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if let Some(marker) = &self.before_dispatch {
            std::fs::write(marker, b"claimed selective model request").unwrap();
            std::future::pending::<()>().await;
        }
        ModelFixture.stream(model_request.clone()).await
    }
}

#[tokio::test]
async fn foreground_receipt_requires_the_selected_route_and_current_owner() {
    use pi_rs_durable::runtime::Error as RuntimeError;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let adapter = Arc::new(ForegroundAdapter::default());
    let open =
        || Scheduler::open_paused_with_provider_adapter(&path, options(), adapter.clone()).unwrap();
    let mut scheduler = open();
    let config = || Config {
        model: "validated-endpoint-route".into(),
        system_prompt: String::new(),
        max_output_tokens: 128,
    };
    let id = scheduler.create_conversation(config()).unwrap();
    let other = scheduler.create_conversation(config()).unwrap();
    let validate = |model: &str| {
        if model == "validated-endpoint-route" {
            Ok(())
        } else {
            Err(RuntimeError::Invalid("endpoint changed".into()))
        }
    };
    assert!(
        scheduler
            .deferred_compaction_authority(id, validate)
            .is_err()
    );
    for message in ["past input", "recent input"] {
        scheduler.submit(id, None, message.into()).unwrap();
        scheduler.wait(id).await.unwrap();
    }
    scheduler.select_provider_adapter(id, true).unwrap();
    scheduler.select_provider_adapter(other, true).unwrap();
    let stale = scheduler
        .deferred_compaction_authority(id, validate)
        .unwrap();
    scheduler.shutdown().await.unwrap();

    let mut scheduler = open();
    assert!(
        scheduler
            .deferred_compaction_authority(id, |_| {
                Err(RuntimeError::Invalid("wrong endpoint".into()))
            })
            .is_err()
    );
    let authority = scheduler
        .deferred_compaction_authority(id, validate)
        .unwrap();
    let other_authority = scheduler
        .deferred_compaction_authority(other, validate)
        .unwrap();
    // This current-thread test stages inputs and starts shutdown before the
    // scheduled worker can run. Shutdown leaves the pending operation in place.
    let operation = scheduler
        .request_foreground_manual_compaction(&authority, 0, None, false)
        .unwrap()
        .unwrap();
    let submission = Uuid::new_v4();
    let stage = |scheduler: &mut Scheduler, authority, submission| {
        scheduler.stage_foreground_compaction_input(
            authority,
            operation,
            submission,
            "scoped input".into(),
            InputMode::Steer,
        )
    };
    assert!(stage(&mut scheduler, &stale, submission).is_err());
    assert!(stage(&mut scheduler, &other_authority, submission).is_err());
    stage(&mut scheduler, &authority, submission).unwrap();
    stage(&mut scheduler, &authority, submission).unwrap();
    assert!(
        scheduler
            .foreground_detached_compaction_payload(&stale, operation, submission)
            .is_err()
    );
    assert_eq!(
        scheduler
            .foreground_detached_compaction_payload(&other_authority, operation, submission)
            .unwrap(),
        None
    );
    assert_eq!(
        scheduler
            .foreground_detached_compaction_payload(&authority, operation, submission)
            .unwrap(),
        None
    );
    scheduler.shutdown().await.unwrap();

    let mut scheduler = open();
    let reopened = scheduler
        .deferred_compaction_authority(id, validate)
        .unwrap();
    // Replaying the old receipt does not transfer its withdrawal grant. A new
    // receipt from the reopened grant proves this call reaches the grant check.
    stage(&mut scheduler, &reopened, submission).unwrap();
    let new_submission = Uuid::new_v4();
    stage(&mut scheduler, &reopened, new_submission).unwrap();
    let (_, withdrawn) = scheduler
        .clear_input_queue_with_pending_compaction(
            &reopened,
            operation,
            &[submission, new_submission].into_iter().collect(),
        )
        .unwrap();
    assert_eq!(withdrawn, [new_submission]);
    scheduler.shutdown().await.unwrap();

    let mut harness = Harness::open_paused(&path, options()).unwrap();
    assert!(harness.deferred_compaction_input(submission).is_err());
    harness
        .install_provider_adapter(Arc::new(ForegroundAdapter::default()))
        .unwrap();
    harness.resume(&CancellationToken::new()).await.unwrap();
    let sealed = harness
        .deferred_compaction_seal(id, operation)
        .unwrap()
        .unwrap();
    assert!(sealed.foreground_bound);
    assert_eq!(sealed.receipt_versions.len(), 1);
    assert_eq!(sealed.receipt_versions[0].0, submission);
    let state = harness.conversation(id).unwrap();
    assert!(!state.submissions.iter().any(|input| input.id == submission));
}

async fn stage_foreground_batch(path: &std::path::Path) -> (Uuid, Uuid, [Uuid; 2], [Uuid; 2]) {
    let mut scheduler = Scheduler::open_paused_with_provider_adapter(
        path,
        options(),
        Arc::new(ForegroundAdapter::default()),
    )
    .unwrap();
    let id = scheduler
        .create_conversation(Config {
            model: "native-route".into(),
            system_prompt: String::new(),
            max_output_tokens: 128,
        })
        .unwrap();
    for message in ["old context", "latest context"] {
        scheduler.submit(id, None, message.into()).unwrap();
        scheduler.wait(id).await.unwrap();
    }
    let held_steer = scheduler
        .stage_input(id, "unrelated held steer".into(), InputMode::Steer)
        .unwrap();
    let held_follow = scheduler
        .stage_input(id, "unrelated held follow-up".into(), InputMode::FollowUp)
        .unwrap();
    scheduler.select_provider_adapter(id, true).unwrap();
    scheduler.shutdown().await.unwrap();

    let mut harness = Harness::open_paused(path, options()).unwrap();
    let operation = harness
        .request_manual_compaction_with_deferred_fence(id, 0, None, false)
        .unwrap()
        .unwrap();
    drop(harness);
    let mut scheduler = Scheduler::open_paused_with_provider_adapter(
        path,
        options(),
        Arc::new(ForegroundAdapter::default()),
    )
    .unwrap();
    let authority = scheduler
        .deferred_compaction_authority(id, |route| {
            assert_eq!(route, "native-route");
            Ok(())
        })
        .unwrap();
    let selected = [
        (Uuid::new_v4(), "deferred steer", InputMode::Steer),
        (Uuid::new_v4(), "deferred follow-up", InputMode::FollowUp),
    ];
    for (receipt, text, mode) in selected {
        scheduler
            .stage_foreground_compaction_input(&authority, operation, receipt, text.into(), mode)
            .unwrap();
    }
    scheduler.shutdown().await.unwrap();
    (
        id,
        operation,
        selected.map(|(id, _, _)| id),
        [held_steer, held_follow],
    )
}

#[tokio::test]
async fn applied_compaction_automatically_runs_only_armed_foreground_inputs() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let (id, operation, selected, held) = stage_foreground_batch(&path).await;
    let mut scheduler = Scheduler::open_paused_with_provider_adapter(
        &path,
        options(),
        Arc::new(ForegroundAdapter::default()),
    )
    .unwrap();
    let authority = scheduler
        .deferred_compaction_authority(id, |route| {
            assert_eq!(route, "native-route");
            Ok(())
        })
        .unwrap();
    scheduler
        .arm_foreground_compaction_inputs(authority)
        .unwrap();
    scheduler.schedule(id);
    scheduler.wait(id).await.unwrap();
    let state = scheduler.conversation(id).unwrap();
    assert!(state.manual_compactions.iter().any(|item| {
        item.id == operation && *item.status.outcome() == ManualCompactionStatus::Applied
    }));
    for receipt in selected {
        assert!(
            state.submissions.iter().any(|input| {
                input.id == receipt && matches!(input.status, Status::Done { .. })
            })
        );
    }
    let visible_users: Vec<_> = state
        .messages
        .iter()
        .filter_map(|message| match message {
            pi_rs_core::Message::User { content } => Some(content.as_str()),
            _ => None,
        })
        .collect();
    assert!(visible_users.ends_with(&["deferred steer", "deferred follow-up"]));
    assert!(
        visible_users
            .iter()
            .all(|text| !text.starts_with("unrelated held"))
    );
    for held in held {
        assert!(
            state
                .submissions
                .iter()
                .any(|input| { input.id == held && input.status == Status::Queued })
        );
    }
    assert!(!state.has_runnable_input());
    scheduler.shutdown().await.unwrap();
}

#[tokio::test]
async fn actual_activation_preserves_older_held_across_queued_ordinary_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let (id, _, selected, held) = stage_foreground_batch(&path).await;
    let mut harness = Harness::open_paused(&path, options()).unwrap();
    let ordinary = harness
        .submit(id, None, "ordinary during compaction".into())
        .unwrap();
    drop(harness);
    let mut scheduler = Scheduler::open_paused_with_provider_adapter(
        &path,
        options(),
        Arc::new(ForegroundAdapter::default()),
    )
    .unwrap();
    let authority = scheduler
        .deferred_compaction_authority(id, |route| {
            assert_eq!(route, "native-route");
            Ok(())
        })
        .unwrap();
    scheduler
        .arm_foreground_compaction_inputs(authority)
        .unwrap();
    scheduler.schedule(id);
    scheduler.wait(id).await.unwrap();
    let state = scheduler.conversation(id).unwrap();
    for submission in selected.into_iter().chain([ordinary]) {
        assert!(
            state
                .submissions
                .iter()
                .any(|s| s.id == submission && matches!(s.status, Status::Done { .. }))
        );
    }
    for id in held {
        assert!(
            state
                .submissions
                .iter()
                .any(|s| s.id == id && s.status == Status::Queued)
        );
    }
    let users: Vec<_> = state
        .messages
        .iter()
        .filter_map(|m| match m {
            pi_rs_core::Message::User { content } => Some(content.as_str()),
            _ => None,
        })
        .collect();
    assert!(
        users.ends_with(&[
            "deferred steer",
            "deferred follow-up",
            "ordinary during compaction"
        ]),
        "{users:?}"
    );
    assert!(users.iter().all(|text| !text.starts_with("unrelated held")));
    scheduler.shutdown().await.unwrap();
    let scheduler = Scheduler::open_paused_with_provider_adapter(
        &path,
        options(),
        Arc::new(ForegroundAdapter::default()),
    )
    .unwrap();
    let state = scheduler.conversation(id).unwrap();
    for id in held {
        assert!(
            state
                .submissions
                .iter()
                .any(|s| s.id == id && s.status == Status::Queued)
        );
    }
    scheduler.shutdown().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
#[ignore = "child process fixture for selective activation recovery"]
async fn selective_activation_child_process() {
    let path = std::env::var_os("PI_TEST_SELECTIVE_DB").unwrap();
    let id = Uuid::parse_str(&std::env::var("PI_TEST_SELECTIVE_CONVERSATION").unwrap()).unwrap();
    let marker = std::env::var_os("PI_TEST_SELECTIVE_MARKER").unwrap();
    let adapter = ForegroundAdapter {
        before_dispatch: Some(marker.into()),
        ..Default::default()
    };
    let mut scheduler =
        Scheduler::open_paused_with_provider_adapter(path, options(), Arc::new(adapter)).unwrap();
    let authority = scheduler
        .deferred_compaction_authority(id, |route| {
            assert_eq!(route, "native-route");
            Ok(())
        })
        .unwrap();
    scheduler
        .arm_foreground_compaction_inputs(authority)
        .unwrap();
    scheduler.schedule(id);
    scheduler.wait(id).await.unwrap();
    panic!("the child must be killed during its claimed selective model request");
}

#[cfg(unix)]
#[tokio::test]
async fn killed_selective_activation_reopens_only_after_fresh_route_authority() {
    use std::{process::Command, sync::atomic::Ordering, time::Duration};

    struct Worker(std::process::Child);
    impl Drop for Worker {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let marker = dir.path().join("provider-claim");
    let (id, operation, selected, held) = stage_foreground_batch(&path).await;
    let mut worker = Worker(
        Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", "selective_activation_child_process"])
            .env("PI_TEST_SELECTIVE_DB", &path)
            .env("PI_TEST_SELECTIVE_CONVERSATION", id.to_string())
            .env("PI_TEST_SELECTIVE_MARKER", &marker)
            .spawn()
            .unwrap(),
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while !marker.is_file() {
        assert!(
            worker.0.try_wait().unwrap().is_none(),
            "child exited before model claim"
        );
        assert!(
            std::time::Instant::now() < deadline,
            "model claim never arrived"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    worker.0.kill().unwrap();
    assert!(!worker.0.wait().unwrap().success());

    let adapter = Arc::new(ForegroundAdapter::default());
    let mut scheduler =
        Scheduler::open_paused_with_provider_adapter(&path, options(), adapter.clone()).unwrap();
    let claimed = scheduler.conversation(id).unwrap();
    assert!(
        claimed
            .manual_compactions
            .iter()
            .any(|item| item.id == operation
                && *item.status.outcome() == ManualCompactionStatus::Applied)
    );
    assert!(
        claimed
            .submissions
            .iter()
            .all(|input| { !selected.contains(&input.id) || input.status == Status::Running })
    );
    scheduler.schedule(id);
    let error = scheduler.wait(id).await.unwrap_err();
    assert!(
        error.to_string().contains("validated foreground route"),
        "{error}"
    );
    assert_eq!(adapter.dispatches.load(Ordering::SeqCst), 0);
    let authority = scheduler
        .deferred_compaction_authority(id, |route| {
            assert_eq!(route, "native-route");
            Ok(())
        })
        .unwrap();
    scheduler
        .arm_foreground_compaction_inputs(authority)
        .unwrap();
    scheduler.schedule(id);
    scheduler.wait(id).await.unwrap();
    let state = scheduler.conversation(id).unwrap();
    for receipt in selected {
        assert!(
            state.submissions.iter().any(|input| {
                input.id == receipt && matches!(input.status, Status::Done { .. })
            })
        );
    }
    for parked in held {
        assert!(
            state
                .submissions
                .iter()
                .any(|input| { input.id == parked && input.status == Status::Queued })
        );
    }
    assert_eq!(adapter.dispatches.load(Ordering::SeqCst), 1);
    assert!(!state.has_runnable_input());
    scheduler.shutdown().await.unwrap();
}

struct FittedImageFixture;
#[async_trait]
impl pi_rs_durable::images::ImageProcessor for FittedImageFixture {
    async fn prepare(
        &self,
        bytes: &[u8],
        mime: &str,
        limits: pi_rs_durable::images::ImageLimits,
    ) -> Result<Option<pi_rs_durable::images::PreparedImage>, String> {
        assert_eq!(bytes, b"abc");
        assert_eq!(mime, "image/jpeg");
        assert_eq!(limits, pi_rs_durable::images::ImageLimits::default());
        Ok(Some(pi_rs_durable::images::PreparedImage {
            data: "ZGVm".into(),
            mime_type: "image/png".into(),
            resized: None,
            converted_from: Some(mime.into()),
        }))
    }
}

#[tokio::test]
async fn fitted_deferred_blocks_are_durable_and_rechecked_before_activation() {
    use pi_rs_durable::{
        images::{ModelImageProfile, UserImageAdmission},
        runtime::{DeferredCompactionActivationBlock, DeferredCompactionDisposition},
    };
    use serde_json::json;

    for rejection in [
        None,
        Some(DeferredCompactionActivationBlock::ProviderAdmissionRejected),
        Some(DeferredCompactionActivationBlock::ImageProfileChanged),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let (id, operation, selected_text, held) = stage_foreground_batch(&path).await;
        let mut scheduler = Scheduler::open_paused_with_provider_adapter(
            &path,
            options(),
            Arc::new(ForegroundAdapter::default()),
        )
        .unwrap();
        let authority = scheduler
            .deferred_compaction_authority(id, |_| Ok(()))
            .unwrap();
        let blocks = vec![
            json!({"type":"text","text":"first"}),
            json!({"type":"image","mimeType":"image/jpeg","data":"YWJj"}),
            json!({"type":"text","text":"last"}),
        ];
        let fitted = vec![
            blocks[0].clone(),
            json!({"type":"image","mimeType":"image/png","data":"ZGVm"}),
            blocks[2].clone(),
            json!({"type":"text","text":"Converted from image/jpeg to image/png."}),
        ];
        let admission = UserImageAdmission::new(Arc::new(FittedImageFixture));
        let cancel = CancellationToken::new();
        let receipt_id = Uuid::new_v4();
        for _ in 0..2 {
            let receipt = scheduler
                .stage_fitted_foreground_compaction_input(
                    &authority,
                    operation,
                    receipt_id,
                    blocks.clone(),
                    &admission,
                    InputMode::FollowUp,
                    &cancel,
                )
                .await
                .unwrap();
            assert_eq!(receipt.submission_id, receipt_id);
            assert_eq!(receipt.notes, ["Converted from image/jpeg to image/png."]);
        }
        let mut changed = blocks.clone();
        changed[0]["text"] = json!("a different retry");
        assert!(
            scheduler
                .stage_fitted_foreground_compaction_input(
                    &authority,
                    operation,
                    receipt_id,
                    changed,
                    &admission,
                    InputMode::FollowUp,
                    &cancel,
                )
                .await
                .is_err()
        );
        let pending = scheduler
            .foreground_compaction_batch_status(&authority, operation)
            .unwrap();
        assert_eq!(pending.disposition, DeferredCompactionDisposition::Pending);
        assert_eq!(
            scheduler
                .foreground_detached_compaction_payload(&authority, operation, receipt_id)
                .unwrap(),
            None
        );
        assert_eq!(
            pending.submission_ids,
            [selected_text[0], selected_text[1], receipt_id]
        );
        let old_authority = authority;
        scheduler.shutdown().await.unwrap();

        let adapter = Arc::new(ForegroundAdapter {
            profile: (rejection == Some(DeferredCompactionActivationBlock::ImageProfileChanged))
                .then_some(ModelImageProfile {
                    supports_images: true,
                    limits: Default::default(),
                }),
            reject_image_admission: rejection
                == Some(DeferredCompactionActivationBlock::ProviderAdmissionRejected),
            ..Default::default()
        });
        let mut scheduler =
            Scheduler::open_paused_with_provider_adapter(&path, options(), adapter.clone())
                .unwrap();
        let authority = scheduler
            .deferred_compaction_authority(id, |_| Ok(()))
            .unwrap();
        scheduler
            .arm_foreground_compaction_inputs(authority)
            .unwrap();
        scheduler.schedule(id);
        scheduler.wait(id).await.unwrap();
        scheduler.shutdown().await.unwrap();

        let reopened =
            Scheduler::open_paused_with_provider_adapter(&path, options(), adapter.clone())
                .unwrap();
        assert!(
            reopened
                .foreground_compaction_batch_status(&old_authority, operation)
                .is_err()
        );
        let authority = reopened
            .deferred_compaction_authority(id, |_| Ok(()))
            .unwrap();
        let settled = reopened
            .foreground_compaction_batch_status(&authority, operation)
            .unwrap();
        assert_eq!(
            settled.submission_ids,
            [selected_text[0], selected_text[1], receipt_id]
        );
        assert_eq!(settled.activation_block, rejection);
        assert_eq!(
            settled.disposition,
            if rejection.is_some() {
                DeferredCompactionDisposition::Detached
            } else {
                DeferredCompactionDisposition::Activated
            }
        );
        use pi_rs_durable::runtime::DetachedCompactionPayload;
        let payload = reopened
            .foreground_detached_compaction_payload(&authority, operation, receipt_id)
            .unwrap();
        assert_eq!(
            payload,
            if rejection.is_some() {
                Some(DetachedCompactionPayload::Blocks(blocks.clone()))
            } else {
                None
            }
        );
        let page = reopened
            .foreground_detached_compaction_page(&authority, None, 1)
            .unwrap();
        assert_eq!(
            page.operation_ids,
            if rejection.is_some() {
                vec![operation]
            } else {
                vec![]
            }
        );
        let stale_cursor: pi_rs_durable::runtime::DetachedCompactionCursor =
            serde_json::from_value(serde_json::json!({"version": 0, "offset": 0})).unwrap();
        assert!(
            reopened
                .foreground_detached_compaction_page(&authority, Some(&stale_cursor), 1)
                .is_err()
        );
        let text_payload = reopened
            .foreground_detached_compaction_payload(&authority, operation, selected_text[0])
            .unwrap();
        assert_eq!(
            text_payload,
            if rejection.is_some() {
                Some(DetachedCompactionPayload::Text("deferred steer".into()))
            } else {
                None
            }
        );
        assert!(
            reopened
                .foreground_detached_compaction_payload(&old_authority, operation, receipt_id)
                .is_err()
        );
        if rejection == Some(DeferredCompactionActivationBlock::ProviderAdmissionRejected) {
            use durable_store::{Check, Expected, Mutation, Store};
            let store = Store::open(&path).unwrap();
            let receipt_key =
                format!("runtime/deferred-compaction-input/v1/{receipt_id}").into_bytes();
            let entry = store.get(&receipt_key).unwrap().unwrap();
            let mut record: serde_json::Value = serde_json::from_slice(&entry.value).unwrap();
            assert!(
                record
                    .as_object_mut()
                    .unwrap()
                    .remove("original_v1")
                    .is_some()
            );
            store
                .commit(
                    &[Check {
                        key: receipt_key.clone(),
                        expected: Expected::Version(entry.version),
                    }],
                    &[Mutation::Put {
                        key: receipt_key.clone(),
                        value: serde_json::to_vec(&record).unwrap(),
                    }],
                )
                .unwrap();
            let receipt_version = store.get(&receipt_key).unwrap().unwrap().version;
            assert!(
                reopened
                    .foreground_detached_compaction_payload(&authority, operation, receipt_id)
                    .is_err()
            );
            let seal_key =
                format!("runtime/deferred-compaction-seal/v1/{id}/{operation}").into_bytes();
            let entry = store.get(&seal_key).unwrap().unwrap();
            let mut seal: serde_json::Value = serde_json::from_slice(&entry.value).unwrap();
            let pair = seal["receipt_versions"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|pair| pair[0] == receipt_id.to_string())
                .unwrap();
            pair[1] = serde_json::json!(receipt_version);
            store
                .commit(
                    &[Check {
                        key: seal_key.clone(),
                        expected: Expected::Version(entry.version),
                    }],
                    &[Mutation::Put {
                        key: seal_key.clone(),
                        value: serde_json::to_vec(&seal).unwrap(),
                    }],
                )
                .unwrap();
            assert_eq!(
                reopened
                    .foreground_detached_compaction_payload(&authority, operation, receipt_id)
                    .unwrap(),
                Some(DetachedCompactionPayload::OriginalUnavailable)
            );
            let complete_seal = seal.clone();
            seal.as_object_mut()
                .unwrap()
                .remove("activated_at_settlement");
            seal.as_object_mut().unwrap().remove("activation_block");
            let entry = store.get(&seal_key).unwrap().unwrap();
            store
                .commit(
                    &[Check {
                        key: seal_key.clone(),
                        expected: Expected::Version(entry.version),
                    }],
                    &[Mutation::Put {
                        key: seal_key.clone(),
                        value: serde_json::to_vec(&seal).unwrap(),
                    }],
                )
                .unwrap();
            assert_eq!(
                reopened
                    .foreground_compaction_batch_status(&authority, operation)
                    .unwrap()
                    .disposition,
                DeferredCompactionDisposition::Unknown
            );
            assert_eq!(
                reopened
                    .foreground_detached_compaction_payload(&authority, operation, receipt_id)
                    .unwrap(),
                None
            );
            let entry = store.get(&seal_key).unwrap().unwrap();
            store
                .commit(
                    &[Check {
                        key: seal_key.clone(),
                        expected: Expected::Version(entry.version),
                    }],
                    &[Mutation::Put {
                        key: seal_key,
                        value: serde_json::to_vec(&complete_seal).unwrap(),
                    }],
                )
                .unwrap();
        }
        reopened.shutdown().await.unwrap();

        let harness = Harness::open_paused(&path, options()).unwrap();
        let seal = harness
            .deferred_compaction_seal(id, operation)
            .unwrap()
            .unwrap();
        assert_eq!(seal.activation_block, rejection);
        assert_eq!(seal.activated_at_settlement, Some(rejection.is_none()));
        assert_eq!(
            seal.receipt_versions
                .iter()
                .map(|(id, _)| *id)
                .collect::<Vec<_>>(),
            [selected_text[0], selected_text[1], receipt_id]
        );
        assert!(
            harness
                .deferred_compaction_fitted_input(receipt_id)
                .is_err()
        );
        let state = harness.conversation(id).unwrap();
        assert!(state.manual_compactions.iter().any(|item| {
            item.id == operation && *item.status.outcome() == ManualCompactionStatus::Applied
        }));
        for parked in held {
            assert!(
                state
                    .submissions
                    .iter()
                    .any(|input| input.id == parked && input.status == Status::Queued)
            );
        }
        if rejection.is_none() {
            assert!(adapter.prepared_blocks.lock().unwrap().contains(&fitted));
            let image = state
                .submissions
                .iter()
                .find(|input| input.id == receipt_id)
                .unwrap();
            assert!(matches!(image.status, Status::Done { .. }));
            assert_eq!(image.input_blocks.as_ref().unwrap().blocks, fitted);
            assert!(
                state
                    .content_blocks
                    .values()
                    .any(|binding| { Some(binding) == image.input_blocks.as_ref() })
            );
        } else {
            assert!(adapter.prepared_blocks.lock().unwrap().is_empty());
            assert_eq!(
                adapter.dispatches.load(std::sync::atomic::Ordering::SeqCst),
                0
            );
            assert!(
                state
                    .submissions
                    .iter()
                    .all(|input| { input.id != receipt_id && !selected_text.contains(&input.id) })
            );
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn retry_aware_old_companion_rejects_fence_before_and_after_detached_settlement() {
    use sha2::{Digest, Sha256};
    use std::{
        io::Write,
        process::{Command, Stdio},
    };
    let Some(binary) = std::env::var_os("PI_RETRY_AWARE_OLD_COMPANION") else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let endpoint = "http://127.0.0.1:1/v1/responses";
    let model = format!(
        "test|openai-responses:{:x}",
        Sha256::digest(endpoint.as_bytes())
    );
    for fenced in [false, true] {
        let path = dir.path().join(if fenced { "fenced" } else { "control" });
        let mut h = Harness::open_paused(&path, options()).unwrap();
        let id = h
            .create_conversation(Config {
                model: model.clone(),
                system_prompt: String::new(),
                max_output_tokens: 128,
            })
            .unwrap();
        for text in ["old", "new"] {
            h.submit_and_run(id, None, text.into(), &CancellationToken::new())
                .await
                .unwrap();
        }
        let op = if fenced {
            h.request_manual_compaction_with_deferred_fence(id, 0, None, true)
                .unwrap()
                .unwrap()
        } else {
            h.request_manual_compaction_with_provider_retry(id, 0, None)
                .unwrap()
                .unwrap()
        };
        if fenced {
            h.stage_deferred_compaction_input(DeferredCompactionInput {
                id: Uuid::new_v4(),
                conversation: id,
                operation: op,
                model: model.clone(),
                provider_adapter: None,
                host_route: "detached-host".into(),
                content: "pending".into(),
                mode: InputMode::FollowUp,
            })
            .unwrap();
        }
        drop(h);
        let probe = || {
            let mut child = Command::new(&binary)
                .env("OPENAI_API_KEY", "fixture")
                .arg("--db")
                .arg(&path)
                .args([
                    "--endpoint",
                    endpoint,
                    "--conversation",
                    &id.to_string(),
                    "--rpc",
                ])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            writeln!(child.stdin.take().unwrap(), "{{\"type\":\"get_messages\"}}").unwrap();
            child.wait_with_output().unwrap()
        };
        let old = probe();
        if !fenced {
            assert!(
                old.status.success(),
                "old retry control failed: {}",
                String::from_utf8_lossy(&old.stderr)
            );
            continue;
        }
        assert!(!old.status.success());
        assert!(
            String::from_utf8_lossy(&old.stderr).contains("ForegroundDeferredV1"),
            "{}",
            String::from_utf8_lossy(&old.stderr)
        );
        let mut h = Harness::open_paused(&path, options()).unwrap();
        h.resume(&CancellationToken::new()).await.unwrap();
        assert_eq!(
            *h.conversation(id).unwrap().manual_compactions[0]
                .status
                .outcome(),
            ManualCompactionStatus::Applied
        );
        drop(h);
        let old = probe();
        assert!(!old.status.success());
        assert!(
            String::from_utf8_lossy(&old.stderr).contains("ForegroundDeferredV1"),
            "{}",
            String::from_utf8_lossy(&old.stderr)
        );
    }
}

#[tokio::test]
async fn unfenced_legacy_receipt_cannot_be_staged_or_silently_activated() {
    use durable_store::{Mutation, Store};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let id = h
        .create_conversation(Config {
            model: "test-route".into(),
            system_prompt: String::new(),
            max_output_tokens: 128,
        })
        .unwrap();
    for text in ["old", "new"] {
        h.submit_and_run(id, None, text.into(), &CancellationToken::new())
            .await
            .unwrap();
    }
    let operation = h.request_manual_compaction(id, 0, None).unwrap().unwrap();
    let input = DeferredCompactionInput {
        id: Uuid::new_v4(),
        conversation: id,
        operation,
        model: "test-route".into(),
        provider_adapter: None,
        host_route: "legacy-route".into(),
        content: "old detached input".into(),
        mode: InputMode::FollowUp,
    };
    let store = Store::open(&path).unwrap();
    let before = store.commit_sequence().unwrap();
    assert!(h.stage_deferred_compaction_input(input.clone()).is_err());
    assert_eq!(store.commit_sequence().unwrap(), before);
    // Reproduce a receipt/index left by the earlier unfenced prototype.
    let key = format!("runtime/deferred-compaction-input/v1/{}", input.id).into_bytes();
    let index = format!("runtime/deferred-compaction-index/v1/{id}/{operation}").into_bytes();
    store.commit(&[], &[
        Mutation::Put { key, value: serde_json::to_vec(&input).unwrap() },
        Mutation::Put { key: index, value: serde_json::to_vec(&serde_json::json!({
            "version": 1, "conversation": id, "operation": operation, "model": input.model,
            "provider_adapter": null, "host_route": input.host_route, "ids": [input.id]
        })).unwrap() },
    ]).unwrap();
    drop(store);
    assert!(h.resume(&CancellationToken::new()).await.is_err());
    drop(h);
    let h = Harness::open_paused(&path, options()).unwrap();
    assert_eq!(
        *h.conversation(id).unwrap().manual_compactions[0]
            .status
            .outcome(),
        ManualCompactionStatus::Running
    );
    assert!(h.deferred_compaction_seal(id, operation).unwrap().is_none());
    assert_eq!(h.deferred_compaction_input(input.id).unwrap(), Some(input));
}

#[tokio::test]
async fn fitted_original_deduplicates_and_rejects_oversize_before_admission() {
    use pi_rs_durable::images::UserImageAdmission;
    use serde_json::json;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let (id, operation, _, _) = stage_foreground_batch(&path).await;
    let mut scheduler = Scheduler::open_paused_with_provider_adapter(
        &path,
        options(),
        Arc::new(ForegroundAdapter::default()),
    )
    .unwrap();
    let authority = scheduler
        .deferred_compaction_authority(id, |_| Ok(()))
        .unwrap();
    let admission = UserImageAdmission::new(Arc::new(FittedImageFixture));
    let blocks = vec![json!({"type":"text", "text":"unchanged"})];
    let receipt = Uuid::new_v4();
    scheduler
        .stage_fitted_foreground_compaction_input(
            &authority,
            operation,
            receipt,
            blocks.clone(),
            &admission,
            InputMode::FollowUp,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    let store = durable_store::Store::open(&path).unwrap();
    let key = format!("runtime/deferred-compaction-input/v1/{receipt}");
    let encoded = store.get(key.as_bytes()).unwrap().unwrap();
    let record: serde_json::Value = serde_json::from_slice(&encoded.value).unwrap();
    assert_eq!(record["fitted_v1"], json!(blocks));
    assert_eq!(record["original_v1"], "same_as_fitted");
    let before = store.commit_sequence().unwrap();
    let oversized = vec![json!({"type":"text", "text":"x".repeat(8 * 1024 * 1024)})];
    let rejected = Uuid::new_v4();
    assert!(
        scheduler
            .stage_fitted_foreground_compaction_input(
                &authority,
                operation,
                rejected,
                oversized,
                &admission,
                InputMode::FollowUp,
                &CancellationToken::new()
            )
            .await
            .is_err()
    );
    assert_eq!(store.commit_sequence().unwrap(), before);
    assert!(
        store
            .get(format!("runtime/deferred-compaction-input/v1/{rejected}").as_bytes())
            .unwrap()
            .is_none()
    );
    scheduler.shutdown().await.unwrap();
}

#[tokio::test]
async fn detached_operation_pages_survive_reopen_and_reject_stale_cursor() {
    use pi_rs_durable::runtime::DeferredCompactionDisposition;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let (id, first, _, _) = stage_foreground_batch(&path).await;
    let open = || {
        Scheduler::open_paused_with_provider_adapter(
            &path,
            options(),
            Arc::new(ForegroundAdapter::default()),
        )
        .unwrap()
    };
    let mut scheduler = open();
    scheduler.schedule(id);
    scheduler.wait(id).await.unwrap();
    for text in ["page context one", "page context two"] {
        scheduler.submit(id, None, text.into()).unwrap();
        scheduler.wait(id).await.unwrap();
    }
    scheduler.shutdown().await.unwrap();
    let mut h = Harness::open_paused(&path, options()).unwrap();
    let second = h
        .request_manual_compaction_with_deferred_fence(id, 0, None, false)
        .unwrap()
        .unwrap();
    drop(h);
    let mut scheduler = open();
    let authority = scheduler
        .deferred_compaction_authority(id, |_| Ok(()))
        .unwrap();
    scheduler
        .stage_foreground_compaction_input(
            &authority,
            second,
            Uuid::new_v4(),
            "second detached".into(),
            InputMode::FollowUp,
        )
        .unwrap();
    scheduler.schedule(id);
    scheduler.wait(id).await.unwrap();
    scheduler.shutdown().await.unwrap();
    let mut scheduler = open();
    let authority = scheduler
        .deferred_compaction_authority(id, |_| Ok(()))
        .unwrap();
    assert_eq!(
        scheduler
            .foreground_compaction_batch_status(&authority, first)
            .unwrap()
            .disposition,
        DeferredCompactionDisposition::Detached
    );
    assert_eq!(
        scheduler
            .foreground_compaction_batch_status(&authority, second)
            .unwrap()
            .disposition,
        DeferredCompactionDisposition::Detached
    );
    let first_page = scheduler
        .foreground_detached_compaction_page(&authority, None, 1)
        .unwrap();
    assert_eq!(first_page.operation_ids, [second]);
    let cursor = first_page.next.unwrap();
    let second_page = scheduler
        .foreground_detached_compaction_page(&authority, Some(&cursor), 1)
        .unwrap();
    assert_eq!(second_page.operation_ids, [first]);
    assert!(second_page.next.is_none());
    scheduler
        .set_session_name(id, "changed after page")
        .unwrap();
    assert!(
        scheduler
            .foreground_detached_compaction_page(&authority, Some(&cursor), 1)
            .is_err()
    );
    scheduler.shutdown().await.unwrap();
}

#[tokio::test]
async fn detached_payload_stays_in_the_source_after_current_and_historical_forks() {
    use pi_rs_durable::{observer::Cursor, runtime::DetachedCompactionPayload};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db");
    let (source, operation, [receipt, _], _) = stage_foreground_batch(&path).await;
    let mut scheduler = Scheduler::open_paused_with_provider_adapter(
        &path,
        options(),
        Arc::new(ForegroundAdapter::default()),
    )
    .unwrap();
    // An owner that has not armed the batch can complete the compaction.
    scheduler.schedule(source);
    scheduler.wait(source).await.unwrap();
    let source_authority = scheduler
        .deferred_compaction_authority(source, |_| Ok(()))
        .unwrap();
    let expected = Some(DetachedCompactionPayload::Text("deferred steer".into()));
    assert_eq!(
        scheduler
            .foreground_detached_compaction_payload(&source_authority, operation, receipt)
            .unwrap(),
        expected
    );
    let cut = scheduler.committed_view_head(source).unwrap();
    let current = scheduler.fork(source).unwrap();
    let historical = scheduler.fork_at(source, Cursor(cut.position)).unwrap();
    for child in [current, historical] {
        let authority = scheduler
            .deferred_compaction_authority(child, |_| Ok(()))
            .unwrap();
        assert!(
            scheduler
                .foreground_detached_compaction_page(&authority, None, 4)
                .unwrap()
                .operation_ids
                .is_empty()
        );
        assert_eq!(
            scheduler
                .foreground_detached_compaction_payload(&authority, operation, receipt)
                .unwrap(),
            None
        );
        let state = scheduler.conversation(child).unwrap();
        assert!(!state.messages.is_empty());
        assert!(state.submissions.is_empty());
        assert!(!state.has_runnable_input());
    }
    assert_eq!(
        scheduler
            .foreground_detached_compaction_payload(&source_authority, operation, receipt)
            .unwrap(),
        expected
    );
    scheduler.shutdown().await.unwrap();
}
