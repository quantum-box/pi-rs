//! Standalone checkpointable tools with an explicitly registered replay policy.
use super::{
    AsyncTaskCall, AsyncTaskResult, CodeModeToolDiscovery, DurableAsyncTool, DurableParkCancel,
    DurableTaskHost, DurableTaskResult, DurableToolProgress, DurableToolResume, DurableToolStep,
    DurableWait, ResultBudget, ToolIdentity,
};
use crate::document::OwnedChildReadError;
use crate::task::{Checkpoint, Task, WaitFor, validate_registry_wait};
use crate::task_scheduler::{AdmissionHandle, Handler, Scheduler, Step};
use crate::task_tool::{NestedTaskResult, TaskTool};
use pi_rs_core::{Outcome, Tool, ToolContext, ToolSpec};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

#[cfg(test)]
type ParkHooks = Mutex<HashMap<uuid::Uuid, Box<dyn FnOnce() + Send>>>;
#[cfg(test)]
fn park_hooks() -> &'static ParkHooks {
    static HOOKS: std::sync::OnceLock<ParkHooks> = std::sync::OnceLock::new();
    HOOKS.get_or_init(Default::default)
}
#[cfg(test)]
fn cancel_dispatch_hooks() -> &'static ParkHooks {
    static HOOKS: std::sync::OnceLock<ParkHooks> = std::sync::OnceLock::new();
    HOOKS.get_or_init(Default::default)
}
#[cfg(test)]
pub(super) fn before_woken_cancel_dispatch(id: uuid::Uuid, hook: impl FnOnce() + Send + 'static) {
    cancel_dispatch_hooks()
        .lock()
        .unwrap()
        .insert(id, Box::new(hook));
}
#[cfg(test)]
pub(super) fn after_unsafe_evidence(id: uuid::Uuid, hook: impl FnOnce() + Send + 'static) {
    park_hooks().lock().unwrap().insert(id, Box::new(hook));
}

#[cfg(test)]
fn restart_receipt_hooks() -> &'static ParkHooks {
    static HOOKS: std::sync::OnceLock<ParkHooks> = std::sync::OnceLock::new();
    HOOKS.get_or_init(Default::default)
}
#[cfg(test)]
pub(super) fn after_restart_receipt(id: uuid::Uuid, hook: impl FnOnce() + Send + 'static) {
    restart_receipt_hooks()
        .lock()
        .unwrap()
        .insert(id, Box::new(hook));
}

#[cfg(test)]
fn crash_test_boundary(tool: &str, task: uuid::Uuid, stage: &str) {
    if tool != "root" || std::env::var("PI_TEST_REPLAY_SAFE_CUT").ok().as_deref() != Some(stage) {
        return;
    }
    if let Some(dir) = std::env::var_os("PI_TEST_REPLAY_SAFE_DIR") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::write(dir.join("cut.tmp"), task.to_string()).unwrap();
        std::fs::rename(dir.join("cut.tmp"), dir.join("cut")).unwrap();
        loop {
            std::thread::park();
        }
    }
}

/// Attests that this tool has no non-idempotent effects, including during
/// argument preparation, and may be re-executed after an interrupted attempt.
/// The runtime cannot verify this assertion or join work spawned by the tool.
pub struct ReplaySafeAuthorization(());
impl ReplaySafeAuthorization {
    pub fn host_attests_replay_safe() -> Self {
        Self(())
    }
}

/// Explicitly accepts reconciliation after any interrupted running attempt.
/// A committed park is recoverable; external effects and parked cancellation
/// are the host's responsibility.
pub struct UnsafeDurableAuthorization(());
impl UnsafeDurableAuthorization {
    pub fn interruption_requires_reconciliation() -> Self {
        Self(())
    }
}

/// Host attestation that abort hooks finish cooperatively, have no detached work,
/// and tolerate replay across process loss. The runtime cannot verify this.
pub struct AbortAfterAuthorization(());
impl AbortAfterAuthorization {
    pub fn host_attests_cleanup_safe() -> Self {
        Self(())
    }
}

/// The host attests that the restart-limit hook is replay-safe, cooperative, and starts no detached work.
pub struct RestartAfterAuthorization(());
impl RestartAfterAuthorization {
    pub fn host_attests_cleanup_safe() -> Self {
        Self(())
    }
}

#[allow(clippy::too_many_arguments)] // Registration and both explicit hook policies are bound into identity.
pub(super) fn register(
    scheduler: &mut Scheduler,
    tool: Arc<dyn DurableAsyncTool>,
    implementation: &str,
    version: u32,
    children: Vec<Arc<TaskTool>>,
    hook: Option<(String, Arc<dyn crate::extension::Hook>)>,
    block_results: bool,
    abort_after: bool,
    restart_after: bool,
    unavailable: bool,
    park_cancel: Option<(String, Arc<dyn DurableParkCancel>, bool)>,
) -> Result<Arc<TaskTool>, String> {
    register_with_policy(
        scheduler,
        tool,
        implementation,
        version,
        children,
        true,
        hook,
        block_results,
        abort_after,
        restart_after,
        unavailable,
        park_cancel.map(|(id, callback, retry)| (id, callback, retry, false)),
    )
}

pub(super) fn register_unsafe(
    scheduler: &mut Scheduler,
    tool: Arc<dyn DurableAsyncTool>,
    implementation: &str,
    version: u32,
    children: Vec<Arc<TaskTool>>,
    hook: Option<(String, Arc<dyn crate::extension::Hook>)>,
) -> Result<Arc<TaskTool>, String> {
    register_with_policy(
        scheduler,
        tool,
        implementation,
        version,
        children,
        false,
        hook,
        false,
        false,
        false,
        false,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn register_unsafe_park_cancel(
    scheduler: &mut Scheduler,
    tool: Arc<dyn DurableAsyncTool>,
    implementation: &str,
    version: u32,
    children: Vec<Arc<TaskTool>>,
    hook: (String, Arc<dyn crate::extension::Hook>),
    park_cancel: (String, Arc<dyn DurableParkCancel>, bool),
    woken: bool,
) -> Result<Arc<TaskTool>, String> {
    register_with_policy(
        scheduler,
        tool,
        implementation,
        version,
        children,
        false,
        Some(hook),
        true,
        true,
        false,
        false,
        Some((park_cancel.0, park_cancel.1, park_cancel.2, woken)),
    )
}

#[allow(clippy::too_many_arguments)] // Explicit policy and hook identity are part of registration.
fn register_with_policy(
    scheduler: &mut Scheduler,
    tool: Arc<dyn DurableAsyncTool>,
    implementation: &str,
    version: u32,
    children: Vec<Arc<TaskTool>>,
    replay_safe: bool,
    hook: Option<(String, Arc<dyn crate::extension::Hook>)>,
    block_results: bool,
    abort_after: bool,
    restart_after: bool,
    unavailable: bool,
    park_cancel: Option<(String, Arc<dyn DurableParkCancel>, bool, bool)>,
) -> Result<Arc<TaskTool>, String> {
    let identity_tool: Arc<dyn Tool> = tool.clone();
    let definition_lease = if park_cancel.as_ref().is_some_and(|(_, _, _, woken)| *woken) {
        Some(
            crate::nested_identity::execution_lease(&identity_tool)
                .map_err(|_| "woken cancel identity busy")?
                .ok_or("woken cancel requires a registered identity lease")?,
        )
    } else {
        None
    };
    let woken_identity = match definition_lease.as_ref() {
        Some(guard) => Some(
            guard
                .as_deref()
                .ok_or("woken cancel identity missing")?
                .to_owned(),
        ),
        None => None,
    };
    if unavailable && (!block_results || abort_after || restart_after || !children.is_empty()) {
        return Err("invalid unavailable registration".into());
    }
    if (abort_after || restart_after) && !block_results {
        return Err("abort hooks require content hooks".into());
    }
    if block_results && hook.is_none() {
        return Err("content hooks require a registration".into());
    }
    let mut identity = ToolIdentity::new(tool.as_ref(), implementation, version)?;
    if let Some((id, _)) = &hook {
        identity = identity.with_before_hook(id.clone())?.with_after_hook();
    }
    jsonschema::validator_for(&tool.spec().parameters).map_err(|_| "invalid tool schema")?;
    let mut names = HashMap::new();
    let mut child_identities = Vec::new();
    for child in children {
        let id = child.identity().ok_or("invalid child identity")?;
        if child.is_direct()
            || (!id.replay_safe && !scheduler.registered_unsafe_checkpointable_child(&child))
        {
            return Err(
                "child must be replay-safe or a registered unsafe checkpointable tool".into(),
            );
        }
        let name = child.spec().name;
        if name.is_empty() || names.insert(name.clone(), child).is_some() {
            return Err("duplicate or empty child name".into());
        }
        child_identities.push((name, id));
    }
    child_identities.sort_by(|a, b| a.0.cmp(&b.0));
    let discriminator = if unavailable {
        7u32
    } else if restart_after {
        6u32
    } else if abort_after {
        5u32
    } else if block_results {
        4u32
    } else {
        1u32
    };
    let encoded = if let Some((cancel_id, _, retry, woken)) = &park_cancel {
        // 8 names the legacy at-most-once contract without park provenance;
        // 9 and 10 bind the retryable and provenance-required contracts.
        #[cfg(test)]
        let legacy_fixture = std::env::var_os("PI_TEST_LEGACY_PARK_CANCEL").is_some();
        #[cfg(not(test))]
        let legacy_fixture = false;
        serde_json::to_vec(&(
            if *woken && *retry {
                16u32
            } else if *woken {
                15u32
            } else if !replay_safe && *retry {
                12u32
            } else if !replay_safe {
                11u32
            } else if *retry {
                9u32
            } else if legacy_fixture {
                8u32
            } else {
                10u32
            },
            &identity,
            &child_identities,
            cancel_id,
            // Preserve older identities for all other registrations.
        ))
    } else {
        serde_json::to_vec(&(discriminator, &identity, &child_identities))
    }
    .map_err(|e| e.to_string())?;
    let encoded = if let Some(expected) = &woken_identity {
        serde_json::to_vec(&(encoded, expected)).map_err(|e| e.to_string())?
    } else {
        encoded
    };
    if encoded.len() > 65536 {
        return Err("definition identity too large".into());
    }
    let hash = Sha256::digest(encoded);
    let kind = if replay_safe {
        format!("pi-rs.replay-safe-async.v1.{hash:x}")
    } else if hook.is_some() {
        if park_cancel.as_ref().is_some_and(|(_, _, _, woken)| *woken) {
            format!("pi-rs.unsafe-park-async.v1.hook.woken.{hash:x}")
        } else {
            format!("pi-rs.unsafe-park-async.v1.hook.{hash:x}")
        }
    } else {
        format!("pi-rs.unsafe-park-async.v1.{hash:x}")
    };
    let spec = tool.spec();
    let has_hook = hook.is_some();
    let handler: Arc<dyn Handler> = Arc::new(Executor {
        stateful: None,
        tool: tool.clone(),
        identity,
        implementation: implementation.into(),
        version,
        children: names,
        hook: hook.map(|(_, hook)| ExecutorHook::Single(hook)),
        replay_safe,
        restart_after,
        block_results,
        unavailable,
        park_cancel: park_cancel.map(|(_, callback, retry, _)| (callback, retry)),
        _conversation_cancel: None,
        conversation_identity: None,
        woken_identity,
    });
    scheduler.install_checkpointable_async_handler(
        kind.clone(),
        version,
        replay_safe,
        handler.clone(),
        abort_after,
        restart_after,
        has_hook,
    )?;
    Ok(Arc::new(
        TaskTool::new(spec, kind, replay_safe, version, handler)
            .with_deferred_arguments()
            .with_script_discovery(tool.as_ref()),
    ))
}

/// Build a replay-safe definition before opening a conversation harness.
/// Selected children must share the same stable and live hook registration.
#[allow(clippy::too_many_arguments)]
pub(super) fn register_conversation_candidate(
    registry: &mut crate::task_scheduler::Registry,
    tool: impl Into<super::ConversationTool>,
    implementation: &str,
    version: u32,
    children: Vec<Arc<TaskTool>>,
    selected: Option<(
        crate::extension::StableExtensionSelection,
        crate::extension::RegistrationEvidence,
        Arc<super::SelectedBeforeHooks>,
    )>,
    replay_safe: bool,
    conversation_cancel: Option<(String, Arc<dyn DurableParkCancel>, bool, bool)>,
) -> Result<Arc<TaskTool>, String> {
    let (tool, stateful): (Arc<dyn DurableAsyncTool>, _) = match tool.into() {
        super::ConversationTool::Checkpointable(tool) => (tool, None),
        super::ConversationTool::Stateful(tool) => {
            if !replay_safe || selected.is_some() || conversation_cancel.is_some() {
                return Err("transactional tool state requires replay-safe conversation execution without hooks".into());
            }
            (tool.clone(), Some(tool))
        }
    };
    let identity_tool: Arc<dyn Tool> = tool.clone();
    let identity_guard = if conversation_cancel.is_some() {
        Some(
            crate::nested_identity::execution_lease(&identity_tool)
                .map_err(|_| "conversation cancel identity busy")?
                .ok_or("conversation cancel requires a registered identity lease")?,
        )
    } else {
        None
    };
    let conversation_identity = match identity_guard.as_ref() {
        Some(guard) => Some(
            guard
                .as_deref()
                .ok_or("conversation cancel identity missing")?
                .to_owned(),
        ),
        None => None,
    };
    let mut identity = ToolIdentity::new(tool.as_ref(), implementation, version)?;
    if let Some((selection, _, _)) = &selected {
        let hook_id = format!(
            "selection-v1:{}",
            serde_json::to_string(selection).map_err(|e| e.to_string())?
        );
        identity = identity.with_before_hook(hook_id)?.with_after_hook();
    }
    jsonschema::validator_for(&tool.spec().parameters).map_err(|_| "invalid tool schema")?;
    let mut names = HashMap::new();
    let mut child_identities = Vec::new();
    for child in children {
        let id = child.identity().ok_or("invalid child identity")?;
        if child.is_direct()
            || ((!id.replay_safe || !replay_safe)
                && !registry.matches_conversation_checkpointable(&id, &child.handler()))
            || !registry.matches_task_tool(&id, &child.handler())
        {
            return Err("child must be a registered replay-safe task tool".into());
        }
        let expected_selection = selected.as_ref().map(|(selection, _, _)| selection);
        let expected_registration = selected.as_ref().map(|(_, registration, _)| registration);
        if registry.conversation_hook_selection(&id) != expected_selection
            || child.conversation_registration() != expected_registration
        {
            return Err("child hook selection must match parent".into());
        }
        let name = child.spec().name;
        if name.is_empty() || names.insert(name.clone(), child).is_some() {
            return Err("duplicate or empty child name".into());
        }
        child_identities.push((name, id));
    }
    child_identities.sort_by(|a, b| a.0.cmp(&b.0));
    let encoded = if let Some(ordinary) = &stateful {
        serde_json::to_vec(&(
            "conversation-tool-state-v1",
            &identity,
            &child_identities,
            ordinary.child_timeout,
        ))
    } else {
        serde_json::to_vec(&(
            if selected.is_some() { 4u32 } else { 1u32 },
            &identity,
            &child_identities,
        ))
    }
    .map_err(|e| e.to_string())?;
    let encoded = if let Some((cancel_identity, _, enabled, woken)) = &conversation_cancel {
        serde_json::to_vec(&(
            if *woken {
                "conversation-woken-cancel-dispatch-v1"
            } else if *enabled {
                "conversation-cancel-dispatch-v1"
            } else {
                "conversation-cancel-v2"
            },
            encoded,
            cancel_identity,
            &conversation_identity,
        ))
        .map_err(|e| e.to_string())?
    } else {
        encoded
    };
    if encoded.len() > 65536 {
        return Err("definition identity too large".into());
    }
    let prefix = if replay_safe {
        "pi-rs.replay-safe-async.v1."
    } else if selected.is_some() {
        "pi-rs.unsafe-park-async.v1.hook."
    } else {
        "pi-rs.unsafe-park-async.v1."
    };
    let kind = format!("{prefix}{:x}", Sha256::digest(encoded));
    let spec = tool.spec();
    if spec != identity.spec {
        return Err("tool specification changed during registration".into());
    }
    let validate_tool = tool.clone();
    let validate_identity = identity.clone();
    let validate_implementation = implementation.to_owned();
    let validate = Arc::new(move || {
        validate_identity.matches(validate_tool.as_ref(), &validate_implementation, version)
    });
    let (selection, registration, hook) = match selected {
        Some((selection, registration, hook)) => (Some(selection), Some(registration), Some(hook)),
        None => (None, None, None),
    };
    let has_hook = hook.is_some();
    let has_conversation_cancel = conversation_cancel.is_some();
    let code_mode_children = if spec.name == "codemode" {
        tool.code_mode_host()
            .map(|foreground| crate::task_tool::CodeModeChildren {
                advisor: tool.clone(),
                tools: names.values().cloned().collect(),
                foreground,
            })
    } else {
        None
    };
    let handler: Arc<dyn Handler> = Arc::new(Executor {
        stateful,
        tool: tool.clone(),
        identity,
        implementation: implementation.into(),
        version,
        children: names,
        hook: hook.map(ExecutorHook::Selected),
        replay_safe,
        restart_after: false,
        block_results: has_hook,
        unavailable: false,
        park_cancel: None,
        _conversation_cancel: conversation_cancel,
        conversation_identity,
        woken_identity: None,
    });
    let mut adapter = TaskTool::new(spec, kind, replay_safe, version, handler)
        .with_deferred_arguments()
        .with_script_discovery(tool.as_ref());
    adapter.code_mode_children = code_mode_children;
    if has_hook {
        adapter = adapter.with_conversation_hooks(
            selection.clone().ok_or("missing selection")?,
            registration.ok_or("missing registration")?,
        );
    }
    let adapter = Arc::new(adapter);
    registry.register_conversation_checkpointable(&adapter, validate, selection)?;
    if has_conversation_cancel {
        registry.enable_conversation_claim_handler(&adapter)?;
    }
    Ok(adapter)
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ParkCheckpoint {
    version: u32,
    arguments: serde_json::Value,
    checkpoint: serde_json::Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    park_attempt: Option<uuid::Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reported_metadata: Option<ReportedMetadata>,
}

pub(crate) fn park_subject_result_matches(
    task: &Task,
    attempt: uuid::Uuid,
    arguments: &serde_json::Value,
    result: &[u8],
) -> bool {
    let Ok(park) = serde_json::from_value::<ParkCheckpoint>(task.checkpoint().data.clone()) else {
        return false;
    };
    let matching_version = match (park.version, park.park_attempt) {
        (1, None) => true,
        (2, Some(saved)) => saved == attempt,
        _ => false,
    };
    matching_version
        && park.arguments == *arguments
        && matches!(
            serde_json::from_slice::<DurableToolStep>(result),
            Ok(DurableToolStep::Park { checkpoint, .. }) if park.checkpoint == checkpoint
        )
}

fn parked_task_woke(task: &Task) -> bool {
    task.ended_children().is_some()
        || (task.replay_safe()
            && (task.registry_wake().is_some() || task.code_mode_submission_woke()))
}

/// Records which committed park supplied the arguments for an undispatched wake.
#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct RestartParkSubjectIntent {
    pub(crate) wake_attempt: uuid::Uuid,
    park_attempt: uuid::Uuid,
    intent_version: u64,
    result_version: u64,
}

pub(crate) struct RestartParkSubjectEvidence {
    pub(crate) proof: RestartParkSubjectIntent,
    pub(crate) dispatch: Task,
    pub(crate) checks: Vec<durable_store::Check>,
}

pub(crate) fn restart_park_subject_evidence(
    store: &durable_store::Store,
    task: &Task,
    wake_attempt: uuid::Uuid,
) -> Result<Option<RestartParkSubjectEvidence>, durable_store::Error> {
    use crate::task::{TaskOwner, TaskState};
    use durable_store::{Check, Expected};

    if wake_attempt.is_nil()
        || !task.replay_safe()
        || !task.is_task_tool()
        || !matches!(task.owner(), TaskOwner::Task(_))
        || task.checkpoint().phase != "replay-safe-async-wait"
        || (!task.holds_restart_cleanup()
            && (task.state() != &TaskState::Running
                || task.abort_requested()
                || task.attempt_id() != Some(wake_attempt)
                || !parked_task_woke(task)))
    {
        return Ok(None);
    }
    let Ok(park) = serde_json::from_value::<ParkCheckpoint>(task.checkpoint().data.clone()) else {
        return Ok(None);
    };
    let Some(park_attempt) = park
        .park_attempt
        .filter(|id| !id.is_nil() && *id != wake_attempt)
    else {
        return Ok(None);
    };
    if park.version != 2 {
        return Ok(None);
    }
    let wake_key = format!(
        "durable/replay-safe-async/{}/{wake_attempt}/intent",
        task.id()
    )
    .into_bytes();
    if store.get(&wake_key)?.is_some() || store.first_commit_for_key(&wake_key)?.is_some() {
        return Ok(None);
    }

    let intent_key = format!(
        "durable/replay-safe-async/{}/{park_attempt}/intent",
        task.id()
    )
    .into_bytes();
    let mut result_key = intent_key.clone();
    result_key.extend_from_slice(b"/result");
    let (Some(intent_entry), Some(result_entry)) =
        (store.get(&intent_key)?, store.get(&result_key)?)
    else {
        return Ok(None);
    };
    let Ok(intent) = serde_json::from_slice::<Task>(&intent_entry.value) else {
        return Ok(None);
    };
    if intent.id() != task.id()
        || intent.owner() != task.owner()
        || intent.kind() != task.kind()
        || intent.definition_version() != task.definition_version()
        || intent.input() != task.input()
        || intent.restart_limit() != task.restart_limit()
        || !intent.replay_safe()
        || !intent.is_task_tool()
        || intent.state() != &TaskState::Running
        || intent.abort_requested()
        || intent.attempt_id() != Some(park_attempt)
        || intent.checkpoint().data.get("arguments") != Some(&park.arguments)
        || !serde_json::from_slice::<DurableToolStep>(&result_entry.value).is_ok_and(
            |result| matches!(result, DurableToolStep::Park { checkpoint, .. } if checkpoint == park.checkpoint),
        )
    {
        return Ok(None);
    }

    // The original park result must have committed with this task.
    let (Some(intent_commit), Some(result_commit)) = (
        store.commit_for_version(&intent_key, intent_entry.version)?,
        crate::task_scheduler::replay_safe_subject_result_commit(
            store,
            task.id(),
            &result_key,
            result_entry.version,
        )?,
    ) else {
        return Ok(None);
    };
    if intent_commit >= result_commit
        || store.first_commit_for_key(&intent_key)? != Some(intent_commit)
    {
        return Ok(None);
    }

    Ok(Some(RestartParkSubjectEvidence {
        proof: RestartParkSubjectIntent {
            wake_attempt,
            park_attempt,
            intent_version: intent_entry.version,
            result_version: result_entry.version,
        },
        dispatch: intent,
        checks: vec![
            Check {
                key: wake_key,
                expected: Expected::MissingUnchangedSince(result_entry.version),
            },
            Check {
                key: intent_key,
                expected: Expected::Version(intent_entry.version),
            },
            Check {
                key: result_key,
                expected: Expected::Version(result_entry.version),
            },
        ],
    }))
}

pub(crate) fn park_cancel_provenance_checks(
    store: &durable_store::Store,
    task: &Task,
    graph_version: u64,
) -> Result<Vec<durable_store::Check>, String> {
    if !task.replay_safe() {
        return super::unsafe_park_proof::cancel_checks(store, task, graph_version);
    }
    if parked_task_woke(task) {
        return Err("park epoch was already woken".into());
    }
    let parked: ParkCheckpoint = serde_json::from_value(task.checkpoint().data.clone())
        .map_err(|_| "invalid park provenance")?;
    let attempt = parked
        .park_attempt
        .filter(|id| !id.is_nil())
        .ok_or("unproven legacy park")?;
    if parked.version != 2 {
        return Err("unsupported park provenance version".into());
    }
    let intent_key =
        format!("durable/replay-safe-async/{}/{attempt}/intent", task.id()).into_bytes();
    let mut result_key = intent_key.clone();
    result_key.extend_from_slice(b"/result");
    let intent_entry = store
        .get(&intent_key)
        .map_err(|e| e.to_string())?
        .ok_or("missing park intent")?;
    let result_entry = store
        .get(&result_key)
        .map_err(|e| e.to_string())?
        .ok_or("missing park result")?;
    let intent: Task = serde_json::from_slice(&intent_entry.value).map_err(|e| e.to_string())?;
    let result: DurableToolStep =
        serde_json::from_slice(&result_entry.value).map_err(|e| e.to_string())?;
    if intent.id() != task.id()
        || intent.kind() != task.kind()
        || intent.definition_version() != task.definition_version()
        || intent.owner() != task.owner()
        || intent.input() != task.input()
        || intent.attempt_id() != Some(attempt)
        || intent.state() != &crate::task::TaskState::Running
        || intent.abort_requested()
        || !matches!(
            intent.checkpoint().phase.as_str(),
            "replay-safe-async-prepared" | "replay-safe-async-wait"
        )
        || intent.checkpoint().data.get("arguments") != Some(&parked.arguments)
        || !matches!(result, DurableToolStep::Park { checkpoint, .. } if checkpoint == parked.checkpoint)
    {
        return Err("park intent or result mismatch".into());
    }
    let prefix = format!("durable/replay-safe-async/{}/", task.id()).into_bytes();
    for (key, entry) in store.list(&prefix).map_err(|e| e.to_string())? {
        if !key.ends_with(b"/intent") {
            continue;
        }
        let later: Task =
            serde_json::from_slice(&entry.value).map_err(|_| "invalid execution intent")?;
        if later.id() != task.id() {
            return Err("execution intent identity mismatch".into());
        }
        if later.attempt_id() != Some(attempt)
            && later.checkpoint() == task.checkpoint()
            && parked_task_woke(&later)
        {
            return Err("park epoch has a woken execution intent".into());
        }
    }
    Ok(vec![
        durable_store::Check {
            key: intent_key,
            expected: durable_store::Expected::Version(intent_entry.version),
        },
        durable_store::Check {
            key: result_key,
            expected: durable_store::Expected::Version(result_entry.version),
        },
        durable_store::Check {
            key: prefix,
            expected: durable_store::Expected::PrefixUnchangedSince(graph_version),
        },
    ])
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct HookCheckpoint {
    version: u32,
    arguments: serde_json::Value,
    outcome: Option<Outcome>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    host_error: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    invalid_execution_park: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    diagnostics: Vec<crate::runtime::ToolDiagnostic>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    invalid_park_progress: Option<ReportedMetadata>,
}

#[derive(Default, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ReportedMetadata {
    #[serde(
        default,
        deserialize_with = "deserialize_present_details",
        skip_serializing_if = "Option::is_none"
    )]
    details: Option<serde_json::Value>,
    diagnostics: Vec<crate::runtime::ToolDiagnostic>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    diagnostics_truncated: bool,
}

const MAX_REPORTED_DIAGNOSTICS: usize = 30;

impl ReportedMetadata {
    fn is_empty(&self) -> bool {
        self.details.is_none() && self.diagnostics.is_empty() && !self.diagnostics_truncated
    }

    fn from_report(report: &DurableToolProgress) -> Self {
        Self {
            details: report.details.clone(),
            diagnostics: report.diagnostics.clone(),
            diagnostics_truncated: false,
        }
    }

    fn merge(&self, newer: Self) -> Result<Self, String> {
        let mut diagnostics = if newer.diagnostics_truncated {
            // An omitted diagnostic separates the newer suffix from older reports.
            Vec::new()
        } else {
            self.diagnostics.clone()
        };
        diagnostics.extend(newer.diagnostics);
        let mut merged = Self {
            details: newer.details.or_else(|| self.details.clone()),
            diagnostics,
            diagnostics_truncated: self.diagnostics_truncated || newer.diagnostics_truncated,
        };
        let excess = merged
            .diagnostics
            .len()
            .saturating_sub(MAX_REPORTED_DIAGNOSTICS);
        if excess != 0 {
            merged.diagnostics.drain(..excess);
            merged.diagnostics_truncated = true;
        }
        // Keep the latest details and as much of the newest diagnostic suffix as fits.
        while !merged.diagnostics.is_empty()
            && serde_json::to_vec(&merged)
                .map_err(|error| error.to_string())?
                .len()
                > super::MAX_CHECKPOINTABLE_PROGRESS_BYTES
        {
            merged.diagnostics.remove(0);
            merged.diagnostics_truncated = true;
        }
        merged.validate()?;
        Ok(merged)
    }

    fn validate(&self) -> Result<(), String> {
        if !valid_reported_diagnostics(&self.diagnostics)
            || serde_json::to_vec(self)
                .map_err(|error| error.to_string())?
                .len()
                > super::MAX_CHECKPOINTABLE_PROGRESS_BYTES
        {
            return Err("invalid checkpointable progress metadata".into());
        }
        Ok(())
    }
}

/// Older v1 wakes did not copy the completed park attempt into the reservation.
fn unlinked_v1_park_attempt(
    store: &durable_store::Store,
    task: uuid::Uuid,
    wake_commit: u64,
) -> Result<Option<(uuid::Uuid, u64)>, durable_store::Error> {
    use durable_store::Error;

    // A committed park writes Waiting with its result. The wake and execution
    // reservation each write the task before dispatch writes its intent.
    // Inspect only that position. Extra writes can hide the park, and a
    // different park needs its own intervening reservation and settlement.
    let task_key = crate::task_store::key(task);
    let mut park_commit = wake_commit;
    for _ in 0..3 {
        let Some(commit) = store.previous_commit_for_key(&task_key, park_commit)? else {
            return Ok(None);
        };
        park_commit = commit;
    }

    let prefix = format!("durable/replay-safe-async/{task}/");
    let keys = match store.scoped_put_keys_at_commit(prefix.as_bytes(), park_commit) {
        Ok(keys) => keys,
        Err(Error::InvalidSnapshot | Error::DocumentFrameTooLarge) => return Ok(None),
        Err(error) => return Err(error),
    };
    let [key] = keys.as_slice() else {
        return Ok(None);
    };
    let Some(raw) = key
        .strip_prefix(prefix.as_bytes())
        .and_then(|key| key.strip_suffix(b"/intent/result"))
    else {
        return Ok(None);
    };
    let Ok(attempt) = uuid::Uuid::try_parse_ascii(raw) else {
        return Ok(None);
    };
    Ok((raw == attempt.hyphenated().to_string().as_bytes()).then_some((attempt, park_commit)))
}

/// Follow recorded wake intents back through legacy parks. Each hop must
/// identify the exact earlier attempt and its original committed park result.
fn legacy_park_metadata(
    store: &durable_store::Store,
    task: &Task,
    wake_intent_key: &[u8],
) -> Result<ReportedMetadata, String> {
    use crate::task::TaskState;

    let storage_error = |error: durable_store::Error| error.to_string();
    let mut metadata = ReportedMetadata::default();
    let Some(mut wake_commit) = store
        .first_commit_for_key(wake_intent_key)
        .map_err(storage_error)?
    else {
        return Ok(metadata);
    };
    let mut wake = task.clone();
    while wake.checkpoint().phase == "replay-safe-async-wait" && parked_task_woke(&wake) {
        let Ok(park) = serde_json::from_value::<ParkCheckpoint>(wake.checkpoint().data.clone())
        else {
            break;
        };
        if let Some(saved) = park.reported_metadata {
            saved.validate()?;
            return saved.merge(metadata);
        }
        let (attempt, unlinked_commit) = match wake.waking_park_attempt().or(park.park_attempt) {
            Some(attempt) => (attempt, None),
            None if park.version == 1 => {
                let Some((attempt, commit)) =
                    unlinked_v1_park_attempt(store, task.id(), wake_commit)
                        .map_err(storage_error)?
                else {
                    break;
                };
                (attempt, Some(commit))
            }
            None => break,
        };
        if attempt.is_nil()
            || Some(attempt) == wake.attempt_id()
            || park
                .park_attempt
                .is_some_and(|recorded| recorded != attempt)
        {
            break;
        }

        let intent_key =
            format!("durable/replay-safe-async/{}/{attempt}/intent", task.id()).into_bytes();
        let mut result_key = intent_key.clone();
        result_key.extend_from_slice(b"/result");
        let (Some(intent_entry), Some(result)) = (
            store.get(&intent_key).map_err(storage_error)?,
            store.get(&result_key).map_err(storage_error)?,
        ) else {
            break;
        };
        let Ok(intent) = serde_json::from_slice::<Task>(&intent_entry.value) else {
            break;
        };
        if intent.id() != task.id()
            || intent.owner() != task.owner()
            || intent.kind() != task.kind()
            || intent.definition_version() != task.definition_version()
            || intent.input() != task.input()
            || !intent.is_task_tool()
            || !intent.replay_safe()
            || intent.state() != &TaskState::Running
            || intent.abort_requested()
            || intent.attempt_id() != Some(attempt)
            || (unlinked_commit.is_some()
                && intent.checkpoint().data.get("arguments") != Some(&park.arguments))
            || !park_subject_result_matches(&wake, attempt, &park.arguments, &result.value)
        {
            break;
        }

        let (Some(intent_commit), Some(result_commit)) = (
            store
                .commit_for_version(&intent_key, intent_entry.version)
                .map_err(storage_error)?,
            crate::task_scheduler::replay_safe_subject_result_commit(
                store,
                task.id(),
                &result_key,
                result.version,
            )
            .map_err(storage_error)?,
        ) else {
            break;
        };
        if !(intent_commit < result_commit && result_commit < wake_commit)
            || unlinked_commit.is_some_and(|commit| commit != result_commit)
            || store
                .first_commit_for_key(&intent_key)
                .map_err(storage_error)?
                != Some(intent_commit)
        {
            break;
        }

        let progress_key = super::durable_progress_key(task.id(), attempt);
        if let Some(report) = store.get(&progress_key).map_err(storage_error)?
            && let Some(commit) = store
                .commit_for_version(&progress_key, report.version)
                .map_err(storage_error)?
            && intent_commit < commit
            && commit < result_commit
        {
            let report = decode_durable_progress(&report.value)?;
            metadata = ReportedMetadata::from_report(&report).merge(metadata)?;
        }
        wake = intent;
        wake_commit = intent_commit;
    }
    Ok(metadata)
}

fn deserialize_present_details<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<serde_json::Value>, D::Error> {
    serde::Deserialize::deserialize(deserializer).map(Some)
}

impl HookCheckpoint {
    fn size_limit(&self) -> usize {
        // Execution arguments and reported metadata have independent budgets.
        if self.invalid_park_progress.is_some() {
            65536 + super::MAX_CHECKPOINTABLE_PROGRESS_BYTES
        } else {
            65536
        }
    }
}

fn decode_after_checkpoint(data: &serde_json::Value) -> Result<HookCheckpoint, String> {
    let checkpoint: HookCheckpoint =
        serde_json::from_value(data.clone()).map_err(|_| "invalid after checkpoint")?;
    if serde_json::to_vec(data).map_err(|e| e.to_string())?.len() > checkpoint.size_limit() {
        return Err("after checkpoint exceeds limit".into());
    }
    if checkpoint.invalid_execution_park && checkpoint.host_error.as_deref() != Some("invalid_park")
    {
        return Err("invalid execution park checkpoint".into());
    }
    if let Some(progress) = &checkpoint.invalid_park_progress
        && (!checkpoint.invalid_execution_park || progress.validate().is_err())
    {
        return Err("invalid execution park progress".into());
    }
    Ok(checkpoint)
}

pub(crate) fn invalid_raw_checkpoint() -> Result<Checkpoint, String> {
    let data = serde_json::to_value(HookCheckpoint {
        version: 1,
        arguments: serde_json::json!({}),
        outcome: Some(Outcome::Failed(
            "Invalid tool arguments: invalid checkpointable arguments".into(),
        )),
        host_error: Some("invalid_arguments".into()),
        invalid_execution_park: false,
        diagnostics: Vec::new(),
        invalid_park_progress: None,
    })
    .map_err(|error| error.to_string())?;
    Ok(Checkpoint {
        phase: "replay-safe-async-after".into(),
        data,
    })
}
pub(crate) fn after_checkpoint_evidence(
    data: &serde_json::Value,
) -> Result<super::ReplaySafeAfterEvidence, String> {
    checked_after_checkpoint_evidence(data).map(|(evidence, _)| evidence)
}

pub(crate) fn after_checkpoint_has_execution(task: &Task) -> bool {
    checked_after_checkpoint_evidence(&task.checkpoint().data).is_ok_and(
        |(evidence, invalid_execution_park)| {
            matches!(evidence, super::ReplaySafeAfterEvidence::ToolOutcome(_))
                || (invalid_execution_park && task.replay_safe())
        },
    )
}

/// Older schedulers held an executed invalid park as a successful transition.
pub(crate) fn held_invalid_park_failure_reason(task: &Task) -> Option<String> {
    use crate::task::{TaskOwner, TaskState};

    let TaskState::Completing(value) = task.state() else {
        return None;
    };
    if !task.is_task_tool()
        || !task.replay_safe()
        || !matches!(task.owner(), TaskOwner::Task(_))
        || task.retains_task_children_on_success()
        || task.retired_attempt_id().is_none()
        || task.checkpoint().phase != "replay-safe-async-after"
        || task
            .checkpoint()
            .data
            .get("invalid_execution_park")
            .and_then(serde_json::Value::as_bool)
            != Some(true)
    {
        return None;
    }
    let (
        super::ReplaySafeAfterEvidence::HostError {
            code,
            outcome: Outcome::Failed(reason),
        },
        true,
    ) = checked_after_checkpoint_evidence(&task.checkpoint().data).ok()?
    else {
        return None;
    };
    let DurableTaskResult::Rich { task_content_v1 } =
        serde_json::from_value::<DurableTaskResult>(value.clone()).ok()?
    else {
        return None;
    };
    let diagnostic = crate::runtime::ToolDiagnostic {
        severity: crate::runtime::DiagnosticSeverity::Error,
        code: Some(code),
        message: bounded_diagnostic(&reason),
    };
    validate_content_hook_result(&task_content_v1, Some(&diagnostic), false).ok()?;
    Some(reason)
}

/// Match the result saved in the transaction that advanced the execution to after.
pub(crate) fn replay_safe_after_result_matches(task: &Task, result: &[u8]) -> bool {
    match checked_after_checkpoint_evidence(&task.checkpoint().data) {
        Ok((super::ReplaySafeAfterEvidence::ToolOutcome(outcome), false)) => matches!(
            serde_json::from_slice::<DurableToolStep>(result),
            Ok(DurableToolStep::Complete(saved)) if saved == outcome
        ),
        Ok((super::ReplaySafeAfterEvidence::HostError { .. }, true)) => {
            // A rejected park stores the host checkpoint as evidence. There
            // is no committed Tool outcome or wait for that execution.
            serde_json::from_slice::<Checkpoint>(result)
                .is_ok_and(|saved| saved == *task.checkpoint())
        }
        _ => false,
    }
}

fn checked_after_checkpoint_evidence(
    data: &serde_json::Value,
) -> Result<(super::ReplaySafeAfterEvidence, bool), String> {
    let checkpoint = decode_after_checkpoint(data)?;
    if checkpoint.version != 1
        || !checkpoint.arguments.is_object()
        || serde_json::to_vec(&checkpoint.arguments)
            .map_err(|e| e.to_string())?
            .len()
            > 60 * 1024
    {
        return Err("invalid after checkpoint".into());
    }
    let outcome = checkpoint.outcome.ok_or("missing after outcome")?;
    if matches!(outcome, Outcome::Unknown(_) | Outcome::Pending { .. }) {
        return Err("uncertain after outcome".into());
    }
    match checkpoint.host_error {
        Some(code)
            if matches!(
                code.as_str(),
                "blocked" | "invalid_arguments" | "invalid_park" | "tool_unavailable"
            ) && matches!(outcome, Outcome::Failed(_)) =>
        {
            Ok((
                super::ReplaySafeAfterEvidence::HostError { code, outcome },
                checkpoint.invalid_execution_park,
            ))
        }
        None => Ok((super::ReplaySafeAfterEvidence::ToolOutcome(outcome), false)),
        _ => Err("invalid host error checkpoint".into()),
    }
}

use crate::task_scheduler::HookFenceError;

struct HookMemo<'a, 'b> {
    admission: &'a AdmissionHandle<'b>,
    cancellation: &'a pi_rs_core::CancellationToken,
    failed: Mutex<Option<HookFenceError>>,
    signal_check: Mutex<Option<durable_store::Check>>,
}
impl HookMemo<'_, '_> {
    fn access(
        &self,
        key: &str,
        value: Option<serde_json::Value>,
    ) -> Result<Option<serde_json::Value>, HookFenceError> {
        // Serialize access with failure publication: a concurrent operation
        // cannot commit after another operation has failed.
        let mut failed = self.failed.lock().map_err(|_| "hook memo unavailable")?;
        if failed.is_some() {
            return Err("hook memo unavailable after failure".into());
        }
        let inserting = value.is_some();
        let signal_check = self
            .signal_check
            .lock()
            .map(|check| check.clone())
            .map_err(|_| HookFenceError::from("hook signal fence unavailable"));
        let result = signal_check
            .and_then(|check| {
                self.admission
                    .replay_safe_hook_memo(key, value, self.cancellation, check.as_ref())
            })
            .and_then(|value| {
                if inserting && value.is_none() {
                    Err("memo insertion failed".into())
                } else {
                    Ok(value)
                }
            });
        if let Err(error) = &result {
            *failed = Some(error.clone());
        }
        result
    }
    fn failure(&self) -> Option<HookFenceError> {
        self.failed.lock().map_or_else(
            |_| Some("hook memo unavailable".into()),
            |failed| failed.clone(),
        )
    }
    fn stage_signal_check(
        &self,
        docs: &mut crate::document::TaskDocuments<'_>,
    ) -> Result<(), String> {
        if let Some(check) = self
            .signal_check
            .lock()
            .map_err(|_| "hook signal fence unavailable")?
            .clone()
        {
            docs.stage_hook_signal_check(check)?;
        }
        Ok(())
    }
}
#[async_trait::async_trait]
impl crate::extension::Memo for HookMemo<'_, '_> {
    async fn get(&self, key: &str) -> Result<Option<serde_json::Value>, String> {
        self.access(key, None).map_err(|error| error.to_string())
    }
    async fn get_or_insert(
        &self,
        key: &str,
        value: serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        self.access(key, Some(value))
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "memo insertion failed".into())
    }
    async fn read_signal(
        &self,
        key: &str,
    ) -> Result<Option<crate::task_store::SignalState>, String> {
        let mut failed = self.failed.lock().map_err(|_| "hook memo unavailable")?;
        if failed.is_some() {
            return Err("hook memo unavailable after failure".into());
        }
        let result: Result<_, HookFenceError> = self
            .admission
            .replay_safe_hook_signal_state(key, self.cancellation)
            .and_then(|(state, check)| {
                let mut saved = self
                    .signal_check
                    .lock()
                    .map_err(|_| "hook signal fence unavailable")?;
                if saved.as_ref().is_some_and(|old| old != &check) {
                    return Err(crate::task_scheduler::UNSAFE_ANCESTOR_BUSY.into());
                }
                *saved = Some(check);
                Ok(state)
            });
        if let Err(error) = &result {
            *failed = Some(error.clone());
        }
        result.map_err(|error| error.to_string())
    }
}

fn validate_content_result_shape(result: &crate::extension::ToolBlockResult) -> Result<(), String> {
    if crate::content::UserContent::from_yield(
        serde_json::Value::Array(result.output.clone()),
        false,
    )
    .is_none()
    {
        return Err("invalid content blocks".into());
    }
    for block in &result.output {
        if block.get("type").and_then(serde_json::Value::as_str) == Some("image") {
            let image = pi_rs_core::ImageContent {
                data: block
                    .get("data")
                    .and_then(serde_json::Value::as_str)
                    .ok_or("invalid image data")?
                    .to_owned(),
                mime_type: block
                    .get("mimeType")
                    .and_then(serde_json::Value::as_str)
                    .ok_or("invalid image type")?
                    .to_owned(),
            };
            image.validate().map_err(|e| e.to_string())?;
        }
    }
    if result.extra.keys().any(|key| {
        !matches!(
            key.as_str(),
            "isError" | "details" | "structuredOutput" | "attachments"
        )
    }) || !result
        .extra
        .get("isError")
        .is_some_and(serde_json::Value::is_boolean)
        || result.extra.get("attachments").is_some_and(|v| {
            serde_json::from_value::<Vec<pi_rs_core::AttachmentRef>>(v.clone()).is_err()
        })
        || result.diagnostics.len() > 32
        || result
            .diagnostics
            .iter()
            .any(|d| d.message.len() > 4096 || d.code.as_ref().is_some_and(|v| v.len() > 256))
    {
        return Err("invalid rich result metadata".into());
    }
    Ok(())
}

fn check_content_result_size(
    result: &crate::extension::ToolBlockResult,
    limit: usize,
) -> Result<(), String> {
    if serde_json::to_vec(result).map_err(|e| e.to_string())?.len() > limit {
        return Err("rich result exceeds size limit".into());
    }
    Ok(())
}

fn validate_content_result(result: &crate::extension::ToolBlockResult) -> Result<(), String> {
    validate_content_result_shape(result)?;
    check_content_result_size(result, 60 * 1024)
}

fn valid_reported_diagnostics(diagnostics: &[crate::runtime::ToolDiagnostic]) -> bool {
    diagnostics.len() <= MAX_REPORTED_DIAGNOSTICS
        && diagnostics.iter().all(|diagnostic| {
            diagnostic.message.len() <= 4096
                && diagnostic
                    .code
                    .as_ref()
                    .is_none_or(|code| code.len() <= 256)
        })
}

fn validate_durable_progress(progress: &DurableToolProgress, size: usize) -> Result<(), String> {
    if size > super::MAX_CHECKPOINTABLE_PROGRESS_BYTES {
        return Err("checkpointable progress exceeds 32 KiB".into());
    }
    // Leave room for the required interruption and truncation diagnostics.
    if !valid_reported_diagnostics(&progress.diagnostics)
        || (progress.dropped_bytes == 0 && progress.dropped_lines != 0)
    {
        return Err("invalid checkpointable progress metadata".into());
    }
    Ok(())
}

fn decode_durable_progress(value: &[u8]) -> Result<DurableToolProgress, String> {
    if value.len() > super::MAX_CHECKPOINTABLE_PROGRESS_BYTES {
        return Err("stored checkpointable progress exceeds 32 KiB".into());
    }
    let progress = serde_json::from_slice(value).map_err(|error| error.to_string())?;
    validate_durable_progress(&progress, value.len())?;
    Ok(progress)
}

pub(crate) fn live_checkpointable_progress(
    store: &durable_store::Store,
    task: uuid::Uuid,
) -> Result<Option<DurableToolProgress>, String> {
    let tasks = crate::task_store::TaskStore::new(store);
    loop {
        let Some(current) = tasks.load(task).map_err(|error| error.to_string())? else {
            return Ok(None);
        };
        if current.task.state() != &crate::task::TaskState::Running
            || current.task.abort_requested()
            || !current.task.is_task_tool()
        {
            return Ok(None);
        }
        let Some(attempt) = current.task.attempt_id() else {
            return Ok(None);
        };
        let entry = store
            .get(&super::durable_progress_key(task, attempt))
            .map_err(|error| error.to_string())?;
        if tasks
            .load(task)
            .map_err(|error| error.to_string())?
            .is_some_and(|latest| latest.version == current.version)
        {
            return entry
                .map(|entry| decode_durable_progress(&entry.value))
                .transpose();
        }
    }
}

#[derive(Clone, Default)]
struct ReportedProgress {
    replacement: DurableToolProgress,
    output: Option<crate::output::OutputBuffer>,
}

impl ReportedProgress {
    fn append(&mut self, chunk: &str, limits: crate::output::OutputLimits) {
        let output = self.output.get_or_insert_with(|| {
            let mut output = crate::output::OutputBuffer::new(limits);
            output.push_str(&self.replacement.text);
            output
        });
        output.push_str(chunk);
    }

    fn snapshot(&mut self) -> DurableToolProgress {
        let mut result = self.replacement.clone();
        if let Some(output) = &mut self.output {
            let window = output.snapshot();
            result.text = window.text;
            result.dropped_bytes = result
                .dropped_bytes
                .saturating_add(window.dropped_bytes as u64);
            result.dropped_lines = result
                .dropped_lines
                .saturating_add(window.dropped_lines as u64);
        }
        result
    }
}

fn cancelled_tool_diagnostic() -> crate::runtime::ToolDiagnostic {
    crate::runtime::ToolDiagnostic {
        severity: crate::runtime::DiagnosticSeverity::Error,
        code: Some("aborted".into()),
        message: "Tool was aborted".into(),
    }
}

fn cancelled_tool_content(
    task: &Task,
    admission: &AdmissionHandle<'_>,
    gate: &crate::runtime::ToolDiagnostic,
) -> Result<
    (
        crate::extension::ToolBlockResult,
        Option<crate::runtime::ToolDiagnostic>,
    ),
    String,
> {
    use crate::runtime::{DiagnosticSeverity, ToolDiagnostic};
    let parked_attempt = if task.checkpoint().phase == "replay-safe-async-wait" {
        serde_json::from_value::<ParkCheckpoint>(task.checkpoint().data.clone())
            .map_err(|_| "invalid progress park checkpoint")?
            .park_attempt
    } else {
        None
    };
    let mut progress = None;
    for attempt in [task.woken_interrupted_attempt(), parked_attempt]
        .into_iter()
        .flatten()
    {
        if let Some(entry) = admission.read_checkpointable_progress(attempt)? {
            progress = Some(decode_durable_progress(&entry.value)?);
            break;
        }
    }
    let mut result = crate::extension::ToolBlockResult {
        output: Vec::new(),
        diagnostics: Vec::new(),
        extra: [("isError".into(), serde_json::json!(true))]
            .into_iter()
            .collect(),
    };
    let truncation = if let Some(progress) = progress {
        if !progress.text.is_empty() {
            result
                .output
                .push(serde_json::json!({"type":"text","text":progress.text}));
        }
        if let Some(details) = progress.details {
            result.extra.insert("details".into(), details);
        }
        result.diagnostics = progress.diagnostics;
        (progress.dropped_bytes > 0).then(|| ToolDiagnostic {
            severity: DiagnosticSeverity::Warn,
            code: Some("truncated".into()),
            message: format!(
                "Output truncated: {} lines, {} bytes dropped",
                progress.dropped_lines, progress.dropped_bytes
            ),
        })
    } else {
        // Older stores and non-reporting tools retain the legacy text input.
        result
            .output
            .push(serde_json::json!({"type":"text","text":gate.message}));
        None
    };
    result.diagnostics.push(gate.clone());
    Ok((result, truncation))
}

pub(super) fn bounded_diagnostic(message: &str) -> String {
    let mut end = message.len().min(4096);
    while !message.is_char_boundary(end) {
        end -= 1;
    }
    message[..end].to_owned()
}

pub(crate) fn validate_content_hook_result(
    result: &crate::extension::ToolBlockResult,
    required: Option<&crate::runtime::ToolDiagnostic>,
    initial: bool,
) -> Result<(), String> {
    validate_content_hook_replacement(result, required)?;
    // The trusted initial projection may duplicate and JSON-escape a bounded raw
    // checkpoint. Receipts use the smaller limit, including their envelope.
    check_content_result_size(result, if initial { 4 * 65536 } else { 60 * 1024 })?;
    if !initial
        && serde_json::to_vec(&DurableTaskResult::Rich {
            task_content_v1: result.clone(),
        })
        .map_err(|e| e.to_string())?
        .len()
            > 60 * 1024
    {
        return Err("rich result exceeds size limit".into());
    }
    Ok(())
}

pub(crate) fn validate_content_hook_replacement(
    result: &crate::extension::ToolBlockResult,
    required: Option<&crate::runtime::ToolDiagnostic>,
) -> Result<(), String> {
    validate_content_result_shape(result)?;
    if let Some(gate) = required
        && (result.extra.get("isError") != Some(&serde_json::Value::Bool(true))
            || !result.diagnostics.contains(gate)
            || (matches!(
                gate.code.as_deref(),
                Some("aborted" | "restart_limit" | "tool_unavailable" | "interrupted")
            ) && (result.extra.contains_key("structuredOutput")
                || result.extra.contains_key("attachments"))))
    {
        return Err("host error metadata cannot be suppressed".into());
    }
    Ok(())
}

struct AbortMemo(std::sync::atomic::AtomicBool);
#[async_trait::async_trait]
impl crate::extension::Memo for AbortMemo {
    async fn get(&self, _: &str) -> Result<Option<serde_json::Value>, String> {
        self.0.store(true, std::sync::atomic::Ordering::Release);
        Err("memo unavailable during abort cleanup".into())
    }
    async fn get_or_insert(
        &self,
        _: &str,
        _: serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        self.0.store(true, std::sync::atomic::Ordering::Release);
        Err("memo unavailable during abort cleanup".into())
    }
}

#[allow(dead_code)] // The woken after path remains disabled until terminal publication is fenced.
enum ConversationAbortClaim<'a> {
    Parked(&'a crate::task_scheduler::ConversationCancelClaim),
    Woken(&'a crate::task_scheduler::WokenConversationCancelClaim),
}
struct ConversationAbortMemo<'a, 'b> {
    admission: &'a AdmissionHandle<'b>,
    handler: &'a dyn Handler,
    claim: ConversationAbortClaim<'a>,
    identity: &'a crate::nested_identity::IdentityLease,
    expected_identity: &'a str,
    marker: &'a [u8],
    snapshot: &'a durable_store::Check,
    nested: bool,
    failed: Mutex<bool>,
}
impl ConversationAbortMemo<'_, '_> {
    fn access(
        &self,
        key: &str,
        value: Option<serde_json::Value>,
    ) -> Result<Option<serde_json::Value>, String> {
        let mut failed = self.failed.lock().map_err(|_| "abort memo unavailable")?;
        if *failed {
            return Err("abort memo unavailable after failure".into());
        }
        let result = match self.claim {
            ConversationAbortClaim::Parked(claim) => self.admission.conversation_cancel_hook_memo(
                self.handler,
                claim,
                self.identity,
                self.expected_identity,
                self.marker,
                self.snapshot,
                key,
                value,
                self.nested,
            ),
            ConversationAbortClaim::Woken(claim) => {
                self.admission.woken_conversation_cancel_hook_memo(
                    self.handler,
                    claim,
                    self.identity,
                    self.expected_identity,
                    self.marker,
                    self.snapshot,
                    key,
                    value,
                )
            }
        };
        if result.is_err() {
            *failed = true;
        }
        result
    }
}
#[async_trait::async_trait]
impl crate::extension::Memo for ConversationAbortMemo<'_, '_> {
    async fn get(&self, key: &str) -> Result<Option<serde_json::Value>, String> {
        self.access(key, None)
    }
    async fn get_or_insert(
        &self,
        key: &str,
        value: serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        self.access(key, Some(value))?
            .ok_or_else(|| "memo insertion failed".into())
    }
}

enum ExecutorHook {
    Single(Arc<dyn crate::extension::Hook>),
    Selected(Arc<super::SelectedBeforeHooks>),
}

struct Executor {
    stateful: Option<Arc<super::CheckpointableTool>>,
    tool: Arc<dyn DurableAsyncTool>,
    identity: ToolIdentity,
    implementation: String,
    version: u32,
    children: HashMap<String, Arc<TaskTool>>,
    hook: Option<ExecutorHook>,
    replay_safe: bool,
    restart_after: bool,
    block_results: bool,
    unavailable: bool,
    park_cancel: Option<(Arc<dyn DurableParkCancel>, bool)>,
    // Identity-bound callback and explicit dispatch opt-in.
    _conversation_cancel: Option<(String, Arc<dyn DurableParkCancel>, bool, bool)>,
    conversation_identity: Option<String>,
    woken_identity: Option<String>,
}

// Tokio's mutex is cancellation-friendly but does not poison on panic. The
// previous synchronous mutex did, so retain that failure fence when an async
// document operation unwinds after partially staging a task step.
struct TaskDocsMutex<T> {
    inner: tokio::sync::Mutex<T>,
    poisoned: std::sync::atomic::AtomicBool,
}

struct TaskDocsGuard<'a, T> {
    inner: tokio::sync::MutexGuard<'a, T>,
    poisoned: &'a std::sync::atomic::AtomicBool,
}

impl<T> TaskDocsMutex<T> {
    fn new(value: T) -> Self {
        Self {
            inner: tokio::sync::Mutex::new(value),
            poisoned: false.into(),
        }
    }
    async fn lock(&self) -> Result<TaskDocsGuard<'_, T>, String> {
        let inner = self.inner.lock().await;
        if self.poisoned.load(std::sync::atomic::Ordering::Acquire) {
            return Err("task documents unavailable after panic".into());
        }
        Ok(TaskDocsGuard {
            inner,
            poisoned: &self.poisoned,
        })
    }
    fn blocking_lock(&self) -> Result<TaskDocsGuard<'_, T>, String> {
        let inner = self.inner.blocking_lock();
        if self.poisoned.load(std::sync::atomic::Ordering::Acquire) {
            return Err("task documents unavailable after panic".into());
        }
        Ok(TaskDocsGuard {
            inner,
            poisoned: &self.poisoned,
        })
    }
    fn into_inner(self) -> Result<T, String> {
        if self.poisoned.load(std::sync::atomic::Ordering::Acquire) {
            return Err("task documents unavailable after panic".into());
        }
        Ok(self.inner.into_inner())
    }
}

impl<T> std::ops::Deref for TaskDocsGuard<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.inner
    }
}
impl<T> std::ops::DerefMut for TaskDocsGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.inner
    }
}
impl<T> Drop for TaskDocsGuard<'_, T> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.poisoned
                .store(true, std::sync::atomic::Ordering::Release);
        }
    }
}

#[cfg(test)]
mod task_docs_mutex_tests {
    use super::TaskDocsMutex;

    #[test]
    fn panic_fences_later_document_access_and_settlement() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let docs = TaskDocsMutex::new(1u8);
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            runtime.block_on(async {
                let mut guard = docs.lock().await.unwrap();
                *guard = 2;
                panic!("fixture panic while staging documents");
            });
        }));
        assert!(panic.is_err());
        assert!(runtime.block_on(docs.lock()).is_err());
        assert!(docs.into_inner().is_err());
    }

    #[test]
    fn cancelled_wait_does_not_poison_document_access() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let docs = TaskDocsMutex::new(1u8);
        runtime.block_on(async {
            let guard = docs.lock().await.unwrap();
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(10), docs.lock())
                    .await
                    .is_err()
            );
            drop(guard);
            assert_eq!(*docs.lock().await.unwrap(), 1);
        });
        assert_eq!(docs.into_inner().unwrap(), 1);
    }
}

struct Host<'a, 'b> {
    task: Task,
    docs: TaskDocsMutex<&'a mut crate::document::TaskDocuments<'b>>,
    children: &'a HashMap<String, Arc<TaskTool>>,
    started: Mutex<HashSet<uuid::Uuid>>,
    immediate: Mutex<HashSet<uuid::Uuid>>,
    cancellation: &'a pi_rs_core::CancellationToken,
    admission: &'a AdmissionHandle<'a>,
    progress: Mutex<ReportedProgress>,
    parked_metadata: ReportedMetadata,
    output_limits: crate::output::OutputLimits,
}

fn encode_tool_state(state: &pi_rs_core::ExtensionState) -> Result<serde_json::Value, String> {
    let bytes = serde_json::to_vec(state).map_err(|_| "invalid tool state")?;
    if bytes.len() > 64 * 1024 {
        return Err("tool state exceeds 64 KiB".into());
    }
    serde_json::from_slice(&bytes).map_err(|_| "invalid tool state".into())
}

impl Host<'_, '_> {
    async fn load_tool_state(
        &self,
    ) -> Result<(crate::document::Address, Option<pi_rs_core::ExtensionState>), String> {
        if !self.admission.is_conversation_checkpointable() {
            return Err("extension state requires a conversation tool".into());
        }
        let mut docs = self.docs.lock().await?;
        let conversation = docs.active_tool_conversation()?;
        let address = super::state_address(
            conversation,
            self.task.kind().ok_or("missing tool definition")?,
        );
        let value = docs.get(&address).map_err(|_| "cannot read tool state")?;
        let state = if let Some(doc) = value {
            let value = serde_json::Value::Object(doc.value);
            let state: pi_rs_core::ExtensionState =
                serde::Deserialize::deserialize(&value).map_err(|_| "invalid tool state")?;
            if encode_tool_state(&state)? != value {
                return Err("invalid tool state".into());
            }
            Some(state)
        } else {
            None
        };
        Ok((address, state))
    }

    fn commit_progress(&self, progress: &DurableToolProgress) -> Result<(), String> {
        let encoded = serde_json::to_vec(progress).map_err(|error| error.to_string())?;
        validate_durable_progress(progress, encoded.len())?;
        self.admission
            .report_checkpointable_progress(self.cancellation, encoded, progress)
    }
}

#[async_trait::async_trait]
impl DurableTaskHost for Host<'_, '_> {
    async fn submit_fitted_user_blocks(&self, input: super::FittedTaskInput) -> Result<(), String> {
        let mut docs = tokio::select! {
            biased;
            _ = self.cancellation.cancelled() => return Err("task image admission cancelled".into()),
            docs = self.docs.lock() => docs?,
        };
        let result = if let Some(target) = input.target {
            docs.submit_fitted_user_blocks_to_session_conversation(
                target,
                input.request_id,
                input.blocks,
                &input.admission,
                input.options,
                input.notify,
                input.entry,
                self.cancellation,
            )
            .await
        } else {
            docs.submit_fitted_user_blocks(
                input.request_id,
                input.blocks,
                &input.admission,
                input.options,
                input.notify,
                input.entry,
                self.cancellation,
            )
            .await
        };
        result.map_err(|error| error.to_string())
    }

    async fn wait_foreground_subagent(
        &self,
        child: &crate::owned_subagent::Admission,
        timeout: std::time::Duration,
    ) -> Result<Option<crate::runtime::Status>, String> {
        use crate::runtime::Status;
        tokio::select! {
            biased;
            _ = self.cancellation.cancelled() => Err("foreground subagent wait cancelled".into()),
            result = tokio::time::timeout(timeout, async {
                loop {
                    let status = self.admission.checkpointable_subagent_status(child)
                        .map_err(|error| error.to_string())?;
                    match status {
                        Status::Done { .. } | Status::Unanswered { .. } => return Ok(Some(status)),
                        _ => tokio::time::sleep(std::time::Duration::from_millis(50)).await,
                    }
                }
            }) => result.unwrap_or(Ok(None)),
        }
    }

    async fn start_foreground_subagent(
        &self,
        request: super::ForegroundSubagentRequest,
    ) -> Result<crate::owned_subagent::Admission, String> {
        self.admission
            .admit_checkpointable_subagent(request, false, self.cancellation)
            .map_err(|error| error.to_string())
    }

    async fn start_code_mode_foreground(
        &self,
        request: super::ForegroundSubagentRequest,
    ) -> Result<crate::owned_subagent::CodeModeForegroundCall, String> {
        self.admission
            .admit_checkpointable_subagent(request, true, self.cancellation)
            .and_then(|admission| crate::owned_subagent::CodeModeForegroundCall::new(&admission))
            .map_err(|error| error.to_string())
    }

    fn admitted_code_mode_foreground(
        &self,
        request: &super::ForegroundSubagentRequest,
    ) -> Result<Option<crate::owned_subagent::CodeModeForegroundCall>, String> {
        crate::owned_subagent::CodeModeForegroundCall::existing(
            self.admission.owner_store(),
            &self.task,
            request,
        )
        .map_err(|error| error.to_string())
    }

    fn code_mode_submission_deadline_reached(&self) -> Option<i64> {
        match self.task.typed_wake() {
            Some(crate::task::TypedWake::SubmissionDeadline(at)) => Some(*at),
            _ => None,
        }
    }

    async fn code_mode_foreground_result(
        &self,
        child: &crate::owned_subagent::CodeModeForegroundCall,
    ) -> Result<Option<Outcome>, String> {
        if self.cancellation.is_cancelled() {
            return Err("Code Mode foreground result requires a live parent".into());
        }
        child
            .outcome(self.admission.owner_store(), &self.task)
            .map_err(|error| error.to_string())
    }

    async fn start_namespaced_child_now(
        &self,
        request: super::NamespacedChildRequest,
    ) -> Result<super::NamespacedChild, String> {
        self.admit_namespaced_child(request, None).await
    }

    async fn start_code_mode_namespaced_child_now(
        &self,
        request: super::NamespacedChildRequest,
        deadline_millis: i64,
    ) -> Result<super::NamespacedChild, String> {
        self.admit_namespaced_child(request, Some(deadline_millis))
            .await
    }

    fn registry_epoch(&self) -> Result<uuid::Uuid, String> {
        self.admission
            .registry_epoch()
            .map_err(|error| error.to_string())
    }

    fn registry_wake(&self) -> Option<crate::task::RegistryWake> {
        self.task.registry_wake()
    }

    fn child_tools(&self) -> Vec<ToolSpec> {
        let mut tools: Vec<_> = self.children.values().map(|tool| tool.spec()).collect();
        tools.sort_unstable_by(|left, right| left.name.cmp(&right.name));
        tools
    }

    async fn report_progress(&self, progress: DurableToolProgress) -> Result<(), String> {
        let mut current = self.progress.lock().map_err(|error| error.to_string())?;
        self.commit_progress(&progress)?;
        *current = ReportedProgress {
            replacement: progress,
            output: None,
        };
        Ok(())
    }

    async fn append_output(&self, chunk: &str) -> Result<(), String> {
        let mut current = self.progress.lock().map_err(|error| error.to_string())?;
        let mut next = current.clone();
        next.append(chunk, self.output_limits);
        self.commit_progress(&next.snapshot())?;
        *current = next;
        Ok(())
    }

    async fn complete_from_progress(&self) -> Result<DurableToolStep, String> {
        let progress = self
            .progress
            .lock()
            .map_err(|error| error.to_string())?
            .snapshot();
        Ok(DurableToolStep::Complete(match progress.details {
            Some(details) => Outcome::SucceededWithDetails {
                output: progress.text,
                details,
            },
            None => Outcome::Succeeded(progress.text),
        }))
    }

    async fn start_child(
        &self,
        key: &str,
        tool: &str,
        input: serde_json::Value,
    ) -> Result<AsyncTaskCall, String> {
        let child = self.children.get(tool).ok_or("child is not registered")?;
        let mut docs = self.docs.lock().await?;
        let call = child.start_child(&self.task, &mut docs, key, input)?;
        self.started
            .lock()
            .map_err(|e| e.to_string())?
            .insert(call.task_id());
        Ok(AsyncTaskCall(call))
    }

    async fn start_child_now(
        &self,
        key: &str,
        tool: &str,
        input: serde_json::Value,
    ) -> Result<AsyncTaskCall, String> {
        let child = self.children.get(tool).ok_or("child is not registered")?;
        let docs = self.docs.lock().await?;
        self.check_immediate_child_key(&docs, key)?;
        let id = self
            .admission
            .admit_checkpointable_child(child, key, input)
            .map_err(|error| error.to_string())?;
        Ok(self
            .record_immediate_child(id)?
            .with_admission_key(key.into()))
    }

    fn code_mode_namespaces(&self) -> Result<Vec<pi_rs_core::CodeModeNamespace>, String> {
        Ok(self.code_mode_tool_discovery()?.namespaces)
    }

    fn code_mode_tool_discovery(&self) -> Result<CodeModeToolDiscovery, String> {
        let mut discovery = self
            .admission
            .code_mode_tool_discovery()
            .map_err(|error| error.to_string())?;
        // Direct children take precedence over namespace children with the same
        // public name when the VM dispatches a call.
        for (name, tool) in self.children {
            discovery.tool_namespaces.remove(name);
            discovery.original_names.remove(name);
            if let Some(namespace) = tool.script_tool_namespace() {
                discovery.tool_namespaces.insert(name.clone(), namespace);
            }
            if let Some(original) = tool.script_tool_original_name() {
                discovery.original_names.insert(name.clone(), original);
            }
        }
        Ok(discovery)
    }

    fn supports_code_mode_start(&self) -> bool {
        self.task.replay_safe()
    }

    async fn code_mode_start(
        &self,
        candidate: pi_rs_core::CodeModeStart,
    ) -> Result<pi_rs_core::CodeModeStart, String> {
        self.admission
            .code_mode_start(self.cancellation, Some(&candidate))
    }

    async fn code_mode_start_compatible(
        &self,
        candidate: pi_rs_core::CodeModeStart,
        legacy_fingerprint: Option<String>,
    ) -> Result<pi_rs_core::CodeModeStart, String> {
        self.admission.code_mode_start_compatible(
            self.cancellation,
            Some(&candidate),
            legacy_fingerprint.as_deref(),
        )
    }

    async fn code_mode_journal(&self) -> Result<crate::code_mode_journal::CodeModeJournal, String> {
        self.admission.code_mode_journal(self.cancellation, None)
    }

    async fn commit_code_mode_journal(
        &self,
        batch: crate::code_mode_journal::CodeModeJournalBatch,
    ) -> Result<crate::code_mode_journal::CodeModeJournal, String> {
        self.admission
            .code_mode_journal(self.cancellation, Some(&batch))
    }

    async fn settled_children_in_commit_order(
        &self,
        calls: &[AsyncTaskCall],
    ) -> Result<Vec<uuid::Uuid>, String> {
        if self.cancellation.is_cancelled()
            || calls.iter().any(|call| !call.0.belongs_to(self.task.id()))
        {
            return Err("ordered results require a live parent and its direct children".into());
        }
        let ids: Vec<_> = calls.iter().map(AsyncTaskCall::task_id).collect();
        self.docs
            .lock()
            .await?
            .settled_children_in_commit_order(&ids)
    }

    async fn cancel_code_mode_children_on_completion(&self) -> Result<(), String> {
        self.docs.lock().await?.cancel_children_on_completion = true;
        Ok(())
    }

    fn code_mode_child_deadline_reached(&self) -> Option<i64> {
        self.task
            .child_wait_deadline()
            .filter(|_| self.task.child_wait_timed_out())
    }

    async fn admitted_code_mode_child(
        &self,
        key: &str,
        namespace: Option<&str>,
        name: &str,
        arguments: &serde_json::Value,
    ) -> Result<Option<(AsyncTaskCall, Option<i64>)>, String> {
        let docs = self.docs.lock().await?;
        docs.admitted_tool_child(key, namespace, name, arguments)?
            .map(|(id, deadline)| {
                self.record_immediate_child(id)
                    .map(|call| (call.with_admission_key(key.into()), deadline))
            })
            .transpose()
    }

    async fn code_mode_child_wait_snapshot(
        &self,
        calls: &[AsyncTaskCall],
    ) -> Result<(Vec<uuid::Uuid>, bool), String> {
        if self.cancellation.is_cancelled()
            || calls.iter().any(|call| !call.0.belongs_to(self.task.id()))
        {
            return Err("Code Mode wait requires a live parent and its direct children".into());
        }
        let ids: Vec<_> = calls.iter().map(AsyncTaskCall::task_id).collect();
        self.docs.lock().await?.child_wait_snapshot(&ids)
    }

    async fn code_mode_work_snapshot(
        &self,
        calls: &[super::CodeModeChild],
    ) -> Result<(Option<usize>, bool), String> {
        if self.cancellation.is_cancelled() {
            return Err("Code Mode wait requires a live parent".into());
        }
        let targets = calls
            .iter()
            .map(|call| match call {
                super::CodeModeChild::Task(call) if call.belongs_to(self.task.id()) => {
                    Ok(crate::task_store::CodeModeWaitTarget::Task(call.task_id()))
                }
                super::CodeModeChild::Task(_) => {
                    Err("Code Mode wait requires its direct children".into())
                }
                super::CodeModeChild::Foreground(call) => call
                    .signal_key(self.admission.owner_store(), &self.task)
                    .map(crate::task_store::CodeModeWaitTarget::Submission)
                    .map_err(|error| error.to_string()),
            })
            .collect::<Result<Vec<_>, String>>()?;
        crate::task_store::TaskStore::new(self.admission.owner_store())
            .code_mode_work_snapshot(&self.task, &targets)
            .map(|(ready, may_park)| (ready.first().copied(), may_park))
            .map_err(|error| error.to_string())
    }

    async fn child_result(&self, child: &AsyncTaskCall) -> Result<Option<AsyncTaskResult>, String> {
        let mut docs = self.docs.lock().await?;
        if !child.0.belongs_to(self.task.id()) {
            return Err("child belongs to another parent".into());
        }
        let immediate = self
            .immediate
            .lock()
            .map_err(|error| error.to_string())?
            .contains(&child.task_id());
        if immediate && !docs.owned_child_has_settled(child.task_id())? {
            return Ok(None);
        }
        let task = docs.get_owned_child(child.task_id())?;
        if let Some(value) = task.nested_tool_failure_result() {
            let DurableTaskResult::Rich { task_content_v1 } = serde_json::from_value(value.clone())
                .map_err(|_| "invalid nested failure result")?
            else {
                return Err("missing rich nested failure result".into());
            };
            validate_content_result(&task_content_v1)?;
            return Ok(Some(AsyncTaskResult::Rich(task_content_v1)));
        }
        if !task.replay_safe()
            && task
                .kind()
                .is_some_and(|kind| kind.starts_with("pi-rs.unsafe-park-async.v1."))
        {
            use crate::task::TaskState;
            if !task.is_terminal() {
                return Ok(None);
            }
            let (receipts, has_intent) = docs.read_unsafe_child_evidence(child.task_id())?;
            let outcome = receipts.into_iter().next().map(|receipt| receipt.outcome);
            return Ok(Some(match task.state() {
                TaskState::Succeeded(value) if value.get("task_content_v1").is_some() => {
                    let result: DurableTaskResult = serde_json::from_value(value.clone()).map_err(|_| "invalid unsafe rich child result")?;
                    let DurableTaskResult::Rich { task_content_v1 } = result else { return Err("missing unsafe rich child result".into()); };
                    validate_content_result(&task_content_v1)?;
                    docs.verify_unsafe_rich_hook_final(&task, value)?;
                    AsyncTaskResult::Rich(task_content_v1)
                }
                TaskState::Succeeded(value) => {
                    let result: Outcome = serde_json::from_value(value.clone()).map_err(|_| "invalid unsafe child result")?;
                    if outcome.is_none() && docs.unsafe_child_no_dispatch(&task, &result)? {
                        return Ok(Some(AsyncTaskResult::Outcome(result)));
                    }
                    let raw = outcome.as_ref().ok_or("unsafe child result lacks receipt")?;
                    let expected = if task.checkpoint().phase == "replay-safe-async-after" { docs.read_unsafe_hook_final(&task, raw)? } else { raw.clone() };
                    if expected != result { return Err("unsafe child result lacks matching final evidence".into()); }
                    AsyncTaskResult::Outcome(result)
                }
                TaskState::Failed(_) if task.checkpoint().phase == "replay-safe-async-after" => {
                    let raw = match outcome {
                        Some(raw) => Some(raw),
                        None => docs.unsafe_no_dispatch_host_failure(&task)?,
                    };
                    if let Some(raw) = raw {
                        if docs.unsafe_after_is_incomplete(&task, &raw)? { AsyncTaskResult::AfterIncomplete(raw) } else { AsyncTaskResult::Uncertain(raw) }
                    } else { AsyncTaskResult::Uncertain(Outcome::Unknown("unsafe child requires reconciliation: after outcome unavailable".into())) }
                }
                TaskState::Failed(reason) => AsyncTaskResult::Uncertain(outcome.unwrap_or_else(|| Outcome::Unknown(format!("unsafe child requires reconciliation: {reason}")))),
                TaskState::Cancelled if has_intent => AsyncTaskResult::Uncertain(outcome.unwrap_or_else(|| Outcome::Unknown("unsafe child was cancelled after dispatch; reconciliation may be required".into()))),
                TaskState::Cancelled => AsyncTaskResult::Cancelled,
                _ => return Err("invalid unsafe child terminal state".into()),
            }));
        }
        let result = child.0.result(&self.task, &mut docs)?;
        let generic = if matches!(result, Some(NestedTaskResult::Succeeded(_))) {
            if let Some(key) = child.0.admission_key() {
                !docs
                    .code_mode_child_identity(key, child.task_id())?
                    .is_checkpointable()
            } else {
                immediate
                    && task.kind().is_some_and(|kind| {
                        self.children.values().any(|child| {
                            child
                                .identity()
                                .is_some_and(|id| id.kind == kind && !id.is_checkpointable())
                        })
                    })
            }
        } else {
            false
        };
        Ok(match result {
            None => None,
            Some(NestedTaskResult::Succeeded(value)) if generic => {
                Some(AsyncTaskResult::Outcome(Outcome::Succeeded(
                    value
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| value.to_string()),
                )))
            }
            Some(NestedTaskResult::Succeeded(value)) => {
                let result: DurableTaskResult = serde::Deserialize::deserialize(&value)
                    .map_err(|_| "child result is not a Tool outcome")?;
                Some(match result {
                    DurableTaskResult::Rich { task_content_v1 } => {
                        validate_content_result(&task_content_v1)?;
                        AsyncTaskResult::Rich(task_content_v1)
                    }
                    DurableTaskResult::Outcome(
                        outcome @ (Outcome::Pending { .. } | Outcome::Unknown(_)),
                    ) => AsyncTaskResult::Uncertain(outcome),
                    DurableTaskResult::Outcome(outcome) => AsyncTaskResult::Outcome(outcome),
                })
            }
            Some(NestedTaskResult::Failed(reason)) => Some(AsyncTaskResult::Failed(reason)),
            Some(NestedTaskResult::Cancelled) => Some(AsyncTaskResult::Cancelled),
        })
    }

    async fn child_subject(
        &self,
        child: &AsyncTaskCall,
    ) -> Result<Option<pi_rs_core::NestedToolSubject>, String> {
        if !child.belongs_to(self.task.id()) {
            return Err("child belongs to another parent".into());
        }
        let task = self.docs.lock().await?.get_owned_child(child.task_id())?;
        if let Some(subject) = task.nested_cancel_subject() {
            if task.woken_interrupted_attempt().is_some() {
                let after = self.child_result_with_after(child).await?;
                return Ok(after
                    .is_some_and(|(_, after)| after.is_some())
                    .then(|| subject.clone()));
            }
            return self
                .docs
                .lock()
                .await?
                .read_nested_park_cancel_subject(child.task_id());
        }
        Ok(task
            .nested_cutoff_subject()
            .or_else(|| task.nested_tool_subject())
            .cloned())
    }

    async fn wait_child_result(
        &self,
        child: &AsyncTaskCall,
        timeout: std::time::Duration,
    ) -> Result<Option<AsyncTaskResult>, String> {
        if !child.0.belongs_to(self.task.id())
            || !self
                .immediate
                .lock()
                .map_err(|error| error.to_string())?
                .contains(&child.task_id())
        {
            return Err("live wait requires an immediately admitted child of this attempt".into());
        }
        tokio::select! {
            biased;
            _ = self.cancellation.cancelled() => Err("child wait cancelled".into()),
            result = tokio::time::timeout(timeout, async {
                loop {
                    if let Some(outcome) = self.child_result(child).await? {
                        return Ok(Some(outcome));
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            }) => result.unwrap_or(Ok(None)),
        }
    }
    async fn child_result_with_after(
        &self,
        child: &AsyncTaskCall,
    ) -> Result<Option<(AsyncTaskResult, Option<crate::extension::ToolBlockResult>)>, String> {
        let Some(result) = self.child_result(child).await? else {
            return Ok(None);
        };
        if !matches!(result, AsyncTaskResult::Uncertain(_)) {
            return Ok(Some((result, None)));
        }
        // Recheck the evidence after contention without holding the document lock.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            if self.cancellation.is_cancelled() {
                return Err("child result read cancelled".into());
            }
            let after = {
                let mut docs = self.docs.lock().await?;
                if !child.0.belongs_to(self.task.id()) {
                    return Err("child belongs to another parent".into());
                }
                let task = docs.get_owned_child(child.task_id())?;
                if let Some(key) = child.0.admission_key() {
                    let identity = docs.code_mode_child_identity(key, child.task_id())?;
                    let handler = self
                        .admission
                        .registered_checkpointable_child_handler(&identity)
                        .map_err(|error| error.to_string())?;
                    docs.read_nested_woken_after(&task, &identity, handler.as_deref())
                } else {
                    let registered = self.children.values().find_map(|adapter| {
                        let identity = adapter.identity()?;
                        (task.kind() == Some(identity.kind.as_str())
                            && task.definition_version() == identity.definition_version)
                            .then(|| (identity, adapter.handler()))
                    });
                    match registered {
                        Some((identity, handler)) => {
                            docs.read_nested_woken_after(&task, &identity, Some(handler.as_ref()))
                        }
                        None => Ok(None),
                    }
                }
            };
            match after {
                Ok(after) => return Ok(Some((result, after))),
                Err(crate::runtime::Error::TaskPublicationBusy)
                    if tokio::time::Instant::now() < deadline =>
                {
                    tokio::select! {
                        biased;
                        _ = self.cancellation.cancelled() => return Err("child result read cancelled".into()),
                        _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => {}
                    }
                }
                Err(error) => return Err(error.to_string()),
            }
        }
    }
}
impl Host<'_, '_> {
    async fn admit_namespaced_child(
        &self,
        request: super::NamespacedChildRequest,
        deadline_millis: Option<i64>,
    ) -> Result<super::NamespacedChild, String> {
        use super::NamespacedChild;
        use crate::task_scheduler::NamespacedToolResolution;

        let docs = self.docs.lock().await?;
        self.check_immediate_child_key(&docs, &request.key)?;
        match self
            .admission
            .resolve_namespaced_child(
                &request,
                self.task.registry_wait_deadline().filter(|_| {
                    self.task.registry_wake() == Some(crate::task::RegistryWake::Deadline)
                }),
            )
            .map_err(|error| error.to_string())?
        {
            NamespacedToolResolution::Registered(tool) => {
                let name = tool.spec_ref().name.clone();
                let key = request.key.clone();
                let id = self
                    .admission
                    .admit_namespaced_child(&tool, request, deadline_millis)
                    .map_err(|error| error.to_string())?;
                let call = self.record_immediate_child(id)?.with_admission_key(key);
                Ok(NamespacedChild::Started { name, call })
            }
            NamespacedToolResolution::Pending {
                observed,
                until_millis,
            } => Ok(NamespacedChild::Pending {
                observed,
                until_millis,
            }),
            NamespacedToolResolution::Unavailable(reason) => {
                Ok(NamespacedChild::Unavailable { reason })
            }
        }
    }

    fn check_immediate_child_key(
        &self,
        documents: &crate::document::TaskDocuments<'_>,
        key: &str,
    ) -> Result<(), String> {
        if self.cancellation.is_cancelled()
            || documents
                .keyed_children
                .iter()
                .any(|(staged, _, _)| staged == key)
        {
            return Err("cannot immediately admit a cancelled or already staged child".into());
        }
        Ok(())
    }

    fn record_immediate_child(&self, id: uuid::Uuid) -> Result<AsyncTaskCall, String> {
        self.immediate
            .lock()
            .map_err(|error| error.to_string())?
            .insert(id);
        Ok(AsyncTaskCall(crate::task_tool::NestedTaskCall::new(
            self.task.id(),
            id,
        )))
    }

    fn code_mode_wait(
        &self,
        calls: &[AsyncTaskCall],
        registry: Option<(uuid::Uuid, i64)>,
    ) -> Result<WaitFor, String> {
        let start = self.admission.code_mode_start(self.cancellation, None)?;
        let journal = self.admission.code_mode_journal(self.cancellation, None)?;
        let deadline = start
            .deadline_millis()?
            .into_iter()
            .chain(journal.pending_child_deadline())
            .min();
        let children = if calls.is_empty() && (registry.is_some() || deadline.is_some()) {
            Vec::new()
        } else {
            self.validate_wait(calls)?
        };
        if let Some((observed, registry_until_millis)) = registry {
            Ok(WaitFor::TasksAnyOrRegistry {
                children,
                observed,
                registry_until_millis,
                until_millis: deadline,
            })
        } else if let Some(until_millis) = deadline {
            Ok(WaitFor::TasksAnyUntil {
                children,
                until_millis,
            })
        } else {
            Ok(WaitFor::TasksAny(children))
        }
    }

    fn code_mode_work_wait(
        &self,
        calls: &[super::CodeModeChild],
        submission_until_millis: Option<i64>,
        registry: Option<(uuid::Uuid, i64)>,
    ) -> Result<WaitFor, String> {
        use super::CodeModeChild;
        let mut children = Vec::new();
        let mut submissions = Vec::new();
        for call in calls {
            match call {
                CodeModeChild::Task(call) => children.push(call.clone()),
                CodeModeChild::Foreground(call) => {
                    let key = call
                        .signal_key(self.admission.owner_store(), &self.task)
                        .map_err(|error| error.to_string())?;
                    if !submissions.contains(&key) {
                        submissions.push(key);
                    }
                }
            }
        }
        let children = if children.is_empty() {
            Vec::new()
        } else {
            self.validate_wait(&children)?
        };
        let until_millis = self
            .admission
            .code_mode_start(self.cancellation, None)?
            .deadline_millis()?;
        Ok(WaitFor::CodeModeWork {
            children,
            submissions,
            submission_until_millis,
            registry,
            until_millis,
        })
    }

    fn validate_wait(
        &self,
        calls: &[AsyncTaskCall],
    ) -> Result<Vec<uuid::Uuid>, WaitValidationError> {
        if calls.is_empty() || calls.len() > 256 {
            return Err(WaitValidationError::Invalid("invalid wait size"));
        }
        // Wait validation runs after runtime.block_on returns. Acquire
        // documents before started children, as in start_child.
        let mut docs = self
            .docs
            .blocking_lock()
            .map_err(WaitValidationError::Host)?;
        let started = self
            .started
            .lock()
            .map_err(|e| WaitValidationError::Host(e.to_string()))?;
        let mut seen = HashSet::new();
        let mut ids = Vec::with_capacity(calls.len());
        for call in calls {
            let id = call.task_id();
            if !call.0.belongs_to(self.task.id()) || !seen.insert(id) {
                return Err(WaitValidationError::Invalid(
                    "wait must name distinct direct children",
                ));
            }
            if !started.contains(&id) {
                docs.read_owned_child(id).map_err(|error| match error {
                    OwnedChildReadError::Invalid(reason) => WaitValidationError::Invalid(reason),
                    OwnedChildReadError::Load(error) => {
                        WaitValidationError::Host(error.to_string())
                    }
                })?;
            }
            ids.push(id);
        }
        Ok(ids)
    }
}

enum WaitValidationError {
    Invalid(&'static str),
    Host(String),
}

impl From<WaitValidationError> for String {
    fn from(error: WaitValidationError) -> Self {
        match error {
            WaitValidationError::Invalid(reason) => reason.into(),
            WaitValidationError::Host(reason) => reason,
        }
    }
}

impl Executor {
    fn conversation_cancel_after_result(
        &self,
        task: &Task,
        arguments: serde_json::Value,
        snapshot: serde_json::Value,
        memo: &ConversationAbortMemo<'_, '_>,
    ) -> Result<serde_json::Value, String> {
        self.bounded_hook_arguments(&arguments)?;
        let stored_gate = cancelled_tool_diagnostic();
        let gate = match memo.claim {
            ConversationAbortClaim::Parked(_) => crate::runtime::ToolDiagnostic {
                message: bounded_diagnostic(&format!(
                    "Tool {} was aborted",
                    self.identity.spec.name
                )),
                ..stored_gate.clone()
            },
            ConversationAbortClaim::Woken(_) => crate::runtime::ToolDiagnostic {
                severity: crate::runtime::DiagnosticSeverity::Error,
                code: Some("interrupted".into()),
                message: bounded_diagnostic(&format!(
                    "Tool {} was interrupted and may have partially run",
                    self.identity.spec.name
                )),
            },
        };
        let (initial, truncation) = cancelled_tool_content(task, memo.admission, &gate)?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| e.to_string())?;
        let mut result = runtime.block_on(async {
            let call = crate::extension::ToolCall {
                name: self.identity.spec.name.clone(),
                arguments,
            };
            let ctx = crate::extension::Context {
                snapshot: &snapshot,
                memo,
            };
            let hooks = self.hook_registry()?;
            let (result, reports) = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                hooks.after_tool_blocks(
                    &call,
                    initial,
                    matches!(task.owner(), crate::task::TaskOwner::Task(_)),
                    &ctx,
                ),
            )
            .await
            .map_err(|_| "abort hook timed out".to_owned())??;
            if !reports.is_empty() {
                return Err("abort hook failed".to_owned());
            }
            Ok(result)
        })?;
        // A host-generated abort is not the Tool's structured result, even if
        // an after hook supplies one. Upstream discards it for this path.
        result.extra.remove("structuredOutput");
        if *memo.failed.lock().map_err(|_| "abort memo unavailable")? {
            return Err("abort hook memo failed".into());
        }
        result.diagnostics.extend(truncation);
        validate_content_hook_result(&result, Some(&gate), false)?;
        // Existing readers authenticate this marker in cancellation receipts.
        // Keep it stable on disk while supplying the tool-specific diagnostic to the hook.
        if gate != stored_gate {
            for diagnostic in &mut result.diagnostics {
                if *diagnostic == gate {
                    *diagnostic = stored_gate.clone();
                }
            }
        }
        let value = serde_json::to_value(DurableTaskResult::Rich {
            task_content_v1: result,
        })
        .map_err(|e| e.to_string())?;
        super::validate_aborted_after_result(&value)?;
        Ok(value)
    }
    fn validate_hook_arguments(&self, args: &serde_json::Value) -> Result<(), String> {
        if !args.is_object()
            || serde_json::to_vec(args).map_err(|e| e.to_string())?.len() > 60 * 1024
            || !jsonschema::validator_for(&self.identity.spec.parameters)
                .is_ok_and(|v| v.is_valid(args))
        {
            return Err("hook arguments exceed limit or do not match schema".into());
        }
        Ok(())
    }
    fn bounded_hook_arguments(&self, args: &serde_json::Value) -> Result<(), String> {
        if !args.is_object()
            || serde_json::to_vec(args).map_err(|e| e.to_string())?.len() > 60 * 1024
        {
            return Err("host result arguments exceed supported bounds".into());
        }
        Ok(())
    }
    fn host_result_checkpoint(
        &self,
        args: serde_json::Value,
        code: &str,
        reason: &str,
    ) -> Result<Step, String> {
        self.host_result_checkpoint_for_phase(args, code, reason, None)
    }

    fn host_result_checkpoint_for_phase(
        &self,
        args: serde_json::Value,
        code: &str,
        reason: &str,
        invalid_park_progress: Option<ReportedMetadata>,
    ) -> Result<Step, String> {
        self.bounded_hook_arguments(&args)?;
        let invalid_execution_park = invalid_park_progress.is_some();
        if !matches!(
            code,
            "blocked" | "invalid_arguments" | "invalid_park" | "tool_unavailable"
        ) {
            return Err("unsupported host result".into());
        }
        // Bound bytes, not characters: diagnostic validation has a 4 KiB
        // byte limit, and UTF-8 characters can occupy up to four bytes.
        let mut end = reason.len().min(2048);
        while !reason.is_char_boundary(end) {
            end -= 1;
        }
        let reason = &reason[..end];
        let message = match code {
            "blocked" => format!("Tool call blocked: {reason}"),
            "invalid_park" if invalid_execution_park => {
                format!("Tool returned an invalid park: {reason}")
            }
            "invalid_park" => format!("Tool call cannot wait at its gates: {reason}"),
            "tool_unavailable" => format!("Tool {reason} is not available"),
            _ => format!("Invalid tool arguments: {reason}"),
        };
        let checkpoint = HookCheckpoint {
            version: 1,
            arguments: args,
            outcome: Some(Outcome::Failed(message)),
            host_error: Some(code.into()),
            invalid_execution_park,
            diagnostics: Vec::new(),
            invalid_park_progress: invalid_park_progress.filter(|progress| !progress.is_empty()),
        };
        let limit = checkpoint.size_limit();
        let data = serde_json::to_value(checkpoint).map_err(|e| e.to_string())?;
        if serde_json::to_vec(&data).map_err(|e| e.to_string())?.len() > limit {
            return Err("host result checkpoint too large".into());
        }
        Ok(Step::Continue(Checkpoint {
            phase: "replay-safe-async-after".into(),
            data,
        }))
    }
    fn hook_registry(&self) -> Result<crate::extension::Resolved, String> {
        let hook: Arc<dyn crate::extension::Hook> =
            match self.hook.as_ref().ok_or("missing hook")? {
                ExecutorHook::Single(hook) => hook.clone(),
                ExecutorHook::Selected(hook) => hook.clone(),
            };
        let mut registry = crate::extension::Registry::default();
        registry
            .install(crate::extension::Extension {
                name: "durable-hook".into(),
                hooks: vec![hook],
                ..Default::default()
            })
            .map_err(|e| e.to_string())?;
        Ok(registry.snapshot().resolve(None))
    }
    fn before(
        &self,
        task: &Task,
        docs: &mut crate::document::TaskDocuments<'_>,
        admission: &AdmissionHandle<'_>,
        cancel: &pi_rs_core::CancellationToken,
    ) -> Result<Step, HookFenceError> {
        admission.replay_safe_durable_check(cancel)?;
        let generation = admission.checkpointable_extension_generation();
        if task.checkpoint().phase == "replay-safe-async-hook-gate"
            && task.checkpoint().data.as_u64().is_none()
        {
            return Err("invalid hook gate checkpoint".into());
        }
        if self.unavailable {
            return Ok(self.host_result_checkpoint(
                task.input().clone(),
                "tool_unavailable",
                &self.identity.spec.name,
            )?);
        }
        let memo = HookMemo {
            admission,
            cancellation: cancel,
            failed: Mutex::new(None),
            signal_check: Mutex::new(None),
        };
        let snapshot = admission.checkpointable_hook_snapshot()?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| e.to_string())?;
        enum BeforeResult {
            Decision(crate::extension::ToolCall, crate::extension::BeforeTool),
            Invalid(serde_json::Value, String),
        }
        let before = runtime.block_on(async {
            let operation = async {
                let args = match self.tool.prepare_arguments(task.input().clone()).await {
                    Ok(args) => args,
                    Err(error) => {
                        self.bounded_hook_arguments(task.input())?;
                        return Ok(BeforeResult::Invalid(task.input().clone(), error.to_string()));
                    }
                };
                self.bounded_hook_arguments(&args)?;
                if let Err(error) = self.validate_hook_arguments(&args) { return Ok(BeforeResult::Invalid(args, error)); }
                let ctx = crate::extension::Context { snapshot: &snapshot, memo: &memo };
                let (call, decision, _) = self.hook_registry()?.before_tool(crate::extension::ToolCall { name: self.identity.spec.name.clone(), arguments: args }, &ctx).await;
                Ok::<_, String>(BeforeResult::Decision(call, decision))
            };
            tokio::select! { biased; _ = cancel.cancelled() => Err("before hook cancelled".into()), result = operation => result }
        });
        if cancel.is_cancelled() {
            return Err("before hook cancelled".into());
        }
        if let Some(error) = memo.failure() {
            return Err(
                if matches!(error, HookFenceError::WriteLockBusy)
                    || matches!(&error, HookFenceError::Other(reason) if reason == crate::task_scheduler::UNSAFE_ANCESTOR_BUSY || reason == "prior unsafe execution evidence requires reconciliation")
                {
                    error
                } else {
                    "task-fenced hook memo failed".into()
                },
            );
        }
        memo.stage_signal_check(docs)?;
        let before = before?;
        admission.replay_safe_durable_check(cancel)?;
        let (call, decision) = match before {
            BeforeResult::Invalid(args, reason) => {
                return Ok(self.host_result_checkpoint(args, "invalid_arguments", &reason)?);
            }
            BeforeResult::Decision(call, decision) => (call, decision),
        };
        match decision {
            crate::extension::BeforeTool::Pass => (),
            crate::extension::BeforeTool::Block(reason) => {
                return Ok(self.host_result_checkpoint(call.arguments, "blocked", &reason)?);
            }
            crate::extension::BeforeTool::Sleep(sleep)
                if admission.is_conversation_checkpointable() && self.replay_safe =>
            {
                let invalid = (sleep.until_millis.is_none() && sleep.signals.is_empty())
                    || sleep.until_millis.is_some_and(|deadline| deadline < 0)
                    || sleep
                        .signals
                        .iter()
                        .any(|key| key.is_empty() || key.len() > 4096)
                    || sleep
                        .signals
                        .iter()
                        .enumerate()
                        .any(|(i, key)| sleep.signals[..i].contains(key));
                if invalid {
                    return Ok(self.host_result_checkpoint(
                        call.arguments,
                        "invalid_park",
                        "invalid extension sleep",
                    )?);
                }
                let condition = if sleep.signals.is_empty() {
                    WaitFor::Sleep {
                        until_millis: sleep.until_millis,
                        signals: vec![],
                    }
                } else {
                    let token = crate::extension::checkpointable_hook_signal_token();
                    let keys = sleep
                        .signals
                        .iter()
                        .map(|key| token.key(key.clone()).map_err(|e| e.to_string()))
                        .collect::<Result<Vec<_>, _>>()?;
                    let (available, check) =
                        admission.replay_safe_hook_wait_keys_available(&keys, cancel)?;
                    docs.stage_hook_signal_check(check)?;
                    if !available {
                        return Ok(self.host_result_checkpoint(
                            call.arguments,
                            "invalid_park",
                            "signal key already consumed or expired",
                        )?);
                    }
                    WaitFor::TypedSleep {
                        until_millis: sleep.until_millis,
                        signals: keys,
                    }
                };
                return Ok(Step::Wait {
                    checkpoint: Checkpoint {
                        phase: "replay-safe-async-hook-gate".into(),
                        data: serde_json::json!(
                            generation.ok_or("missing hook registry generation")?
                        ),
                    },
                    condition,
                    children: vec![],
                });
            }
            _ => return Err("hook sleep is unsupported".into()),
        }
        self.bounded_hook_arguments(&call.arguments)?;
        if let Err(reason) = self.validate_hook_arguments(&call.arguments) {
            return Ok(self.host_result_checkpoint(
                call.arguments,
                "invalid_arguments",
                &reason,
            )?);
        }
        let data = serde_json::to_value(HookCheckpoint {
            version: 1,
            arguments: call.arguments,
            outcome: None,
            host_error: None,
            invalid_execution_park: false,
            diagnostics: Vec::new(),
            invalid_park_progress: None,
        })
        .map_err(|e| e.to_string())?;
        if serde_json::to_vec(&data).map_err(|e| e.to_string())?.len() > 65536 {
            return Err("hook checkpoint too large".into());
        }
        Ok(Step::Continue(Checkpoint {
            phase: "replay-safe-async-prepared".into(),
            data,
        }))
    }
    fn uses_nested_invalid_park_after(&self, task: &Task, admission: &AdmissionHandle<'_>) -> bool {
        self.replay_safe
            && matches!(&self.hook, Some(ExecutorHook::Selected(_)))
            && admission.is_conversation_checkpointable()
            && matches!(task.owner(), crate::task::TaskOwner::Task(_))
    }

    fn nested_subject(
        &self,
        task: &Task,
        arguments: &serde_json::Value,
    ) -> Option<pi_rs_core::NestedToolSubject> {
        if !matches!(task.owner(), crate::task::TaskOwner::Task(_)) {
            return None;
        }
        // The final abort attempt must be able to settle without re-entering
        // a callback that could have interrupted a previous abort. Restart
        // cleanup has its own limit and still uses the verified dispatch.
        if task.is_final_abort_attempt() {
            return None;
        }
        Some(
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                self.tool.nested_call_subject(arguments)
            })) {
                Ok(Ok(None)) => return None,
                Ok(Ok(Some(subject))) => match serde_json::to_string(&subject) {
                    Ok(json) if json.encode_utf16().count() <= 1024 => Ok(subject),
                    Ok(_) => Err("tool subject exceeded 1,024 UTF-16 code units".into()),
                    Err(_) => Err("tool subject could not be encoded as JSON".into()),
                },
                Ok(Err(reason)) => Err(bounded_diagnostic(&reason)),
                Err(payload) => {
                    crate::extension::discard_panic_payload(payload);
                    Err("tool subject callback panicked".into())
                }
            },
        )
    }

    fn stage_nested_subject(
        &self,
        task: &Task,
        docs: &mut crate::document::TaskDocuments<'_>,
        arguments: &serde_json::Value,
        admission: &AdmissionHandle<'_>,
        cancel: &pi_rs_core::CancellationToken,
    ) {
        if let Some(subject) = self.nested_subject(task, arguments) {
            if let Err(reason) = &subject {
                admission.report_checkpointable_subject(cancel, &self.identity.spec.name, reason);
            }
            docs.stage_nested_tool_subject(subject);
        }
    }

    fn stage_after_subject(
        &self,
        task: &Task,
        docs: &mut crate::document::TaskDocuments<'_>,
        arguments: &serde_json::Value,
        admission: &AdmissionHandle<'_>,
        cancel: &pi_rs_core::CancellationToken,
    ) -> Result<(), HookFenceError> {
        if !matches!(task.owner(), crate::task::TaskOwner::Task(_)) {
            return Ok(());
        }
        let verified;
        let arguments = if self.replay_safe && admission.is_conversation_checkpointable() {
            let Some((saved, checks)) = admission.after_subject_arguments()? else {
                return Ok(());
            };
            docs.stage_after_subject_checks(checks);
            verified = saved;
            &verified
        } else {
            arguments
        };
        self.stage_nested_subject(task, docs, arguments, admission, cancel);
        Ok(())
    }

    fn after_blocks(
        &self,
        task: &Task,
        docs: &mut crate::document::TaskDocuments<'_>,
        admission: &AdmissionHandle<'_>,
        cancel: &pi_rs_core::CancellationToken,
        stored: HookCheckpoint,
    ) -> Result<Step, HookFenceError> {
        let HookCheckpoint {
            arguments: args,
            outcome,
            host_error,
            invalid_execution_park,
            mut diagnostics,
            invalid_park_progress,
            ..
        } = stored;
        let outcome = outcome.ok_or("missing completed outcome")?;
        let mut extra = std::collections::BTreeMap::new();
        extra.insert(
            "isError".into(),
            serde_json::json!(
                matches!(outcome, Outcome::Failed(_) | Outcome::Skipped(_))
                    || matches!(&outcome, Outcome::StructuredWithDetails { data, .. } if data["isError"] == true)
            ),
        );
        match &outcome {
            Outcome::SucceededWithDetails { details, .. } => {
                extra.insert("details".into(), details.clone());
            }
            Outcome::Structured { data, attachments }
            | Outcome::StructuredWithDetails {
                data, attachments, ..
            } => {
                if let Outcome::StructuredWithDetails { details, .. } = &outcome {
                    extra.insert("details".into(), details.clone());
                }
                extra.insert("structuredOutput".into(), data.clone());
                extra.insert(
                    "attachments".into(),
                    serde_json::to_value(attachments).map_err(|e| e.to_string())?,
                );
            }
            _ => (),
        }
        if let Some(progress) = invalid_park_progress {
            if let Some(details) = progress.details {
                extra.insert("details".into(), details);
            }
            diagnostics.extend(progress.diagnostics);
            if progress.diagnostics_truncated {
                diagnostics.push(crate::runtime::ToolDiagnostic {
                    severity: crate::runtime::DiagnosticSeverity::Warn,
                    code: Some("truncated".into()),
                    message: "Earlier tool progress diagnostics were omitted".into(),
                });
            }
        }
        let required = if let Some(code) = &host_error {
            let Outcome::Failed(message) = &outcome else {
                return Err("invalid host error outcome".into());
            };
            Some(crate::runtime::ToolDiagnostic {
                severity: crate::runtime::DiagnosticSeverity::Error,
                code: Some(code.clone()),
                message: bounded_diagnostic(message),
            })
        } else {
            None
        };
        diagnostics.extend(required.clone());
        if required.is_none() {
            match &outcome {
                Outcome::Failed(reason) | Outcome::Skipped(reason) => {
                    diagnostics.push(crate::runtime::ToolDiagnostic {
                        severity: crate::runtime::DiagnosticSeverity::Error,
                        message: bounded_diagnostic(reason),
                        code: Some(
                            if matches!(outcome, Outcome::Failed(_)) {
                                "tool_failed"
                            } else {
                                "tool_skipped"
                            }
                            .into(),
                        ),
                    })
                }
                Outcome::Truncated { original_bytes } => {
                    diagnostics.push(crate::runtime::ToolDiagnostic {
                        severity: crate::runtime::DiagnosticSeverity::Warn,
                        message: format!("tool output omitted ({original_bytes} bytes)"),
                        code: Some("output_truncated".into()),
                    })
                }
                _ => (),
            }
        }
        let snapshot = admission.checkpointable_hook_snapshot()?;
        let schema = snapshot
            .get("tool_filters")
            .and_then(|v| v.get("output_schemas"))
            .and_then(|v| v.get(&self.identity.spec.name));
        // Conversation hooks get the structured channel explicitly. Keep
        // schema-governed data out of the implicit text projection in both
        // execution paths, even when it satisfies the schema.
        let suppress_projection = matches!(task.owner(), crate::task::TaskOwner::Conversation(_))
            && schema.is_some()
            && outcome.is_structured();
        let initial = crate::extension::ToolBlockResult {
            output: vec![
                serde_json::json!({"type":"text", "text":if suppress_projection { String::new() } else { outcome.tool_content() }}),
            ],
            diagnostics,
            extra,
        };
        let memo = HookMemo {
            admission,
            cancellation: cancel,
            failed: Mutex::new(None),
            signal_check: Mutex::new(None),
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| e.to_string())?;
        let selected_conversation = matches!(&self.hook, Some(ExecutorHook::Selected(_)))
            && matches!(task.owner(), crate::task::TaskOwner::Conversation(_));
        let rejects_schema = |result: &crate::extension::ToolBlockResult| {
            selected_conversation
                && host_error.is_none()
                && schema.is_some_and(|schema| {
                    crate::runtime::tool_output_schema_rejects(
                        schema,
                        result.extra.get("structuredOutput"),
                        result.extra["isError"] == true,
                    )
                })
        };
        let encode_receipt = |mut result: crate::extension::ToolBlockResult,
                              leading_output: crate::extension::LeadingToolOutput|
         -> Result<Option<serde_json::Value>, String> {
            let schema_rejected_output = rejects_schema(&result);
            if schema_rejected_output {
                result.extra.remove("structuredOutput");
                result.extra.remove("attachments");
            }
            validate_content_hook_replacement(&result, required.as_ref())?;
            let mut value = serde_json::to_value(DurableTaskResult::Rich {
                task_content_v1: result,
            })
            .map_err(|e| e.to_string())?;
            // Keep the host's schema diagnostic reproducible on publication,
            // including when a failed tool supplied invalid structured data.
            if schema_rejected_output {
                value[super::SCHEMA_REJECTED_OUTPUT_FIELD] = serde_json::Value::Bool(true);
            }
            if host_error.is_none()
                && leading_output != crate::extension::LeadingToolOutput::Retained
            {
                value[super::LEADING_TOOL_OUTPUT_FIELD] =
                    serde_json::to_value(leading_output).map_err(|e| e.to_string())?;
            }
            let size = serde_json::to_vec(&value).map_err(|e| e.to_string())?.len();
            Ok((size <= 60 * 1024).then_some(value))
        };
        let fits_mask = |result: &crate::extension::ToolBlockResult, leading| {
            !rejects_schema(result)
                && encode_receipt(result.clone(), leading).is_ok_and(|receipt| receipt.is_some())
        };
        let result = runtime.block_on(async {
            let call = crate::extension::ToolCall {
                name: self.identity.spec.name.clone(),
                arguments: args.clone(),
            };
            let ctx = crate::extension::Context {
                snapshot: &snapshot,
                memo: &memo,
            };
            let nested = matches!(task.owner(), crate::task::TaskOwner::Task(_));
            let operation = async {
                if let Some(ExecutorHook::Selected(hooks)) = &self.hook
                    && selected_conversation
                {
                    return hooks
                        .checked_after_tool_blocks(
                            &call,
                            &initial,
                            nested,
                            &ctx,
                            schema,
                            Some(&fits_mask),
                        )
                        .await;
                }
                let (value, reports) = self
                    .hook_registry()?
                    .after_tool_blocks(&call, initial.clone(), nested, &ctx)
                    .await?;
                if !reports.is_empty() {
                    return Err("block hook failed".into());
                }
                Ok((value, crate::extension::LeadingToolOutput::Retained))
            };
            tokio::select! { biased;
                _ = cancel.cancelled() => Err("after hook cancelled".to_string()),
                result = operation => result,
            }
        });
        if cancel.is_cancelled() {
            return Err("after hook cancelled".into());
        }
        if let Some(error) = memo.failure() {
            return Err(
                if matches!(error, HookFenceError::WriteLockBusy)
                    || matches!(&error, HookFenceError::Other(reason) if reason == crate::task_scheduler::UNSAFE_ANCESTOR_BUSY)
                {
                    error
                } else {
                    "task-fenced hook memo failed".into()
                },
            );
        }
        memo.stage_signal_check(docs)?;
        let (result, leading_output) = result?;
        admission.replay_safe_durable_check(cancel)?;
        let value = match encode_receipt(result, leading_output)? {
            None if selected_conversation => {
                encode_receipt(initial, crate::extension::LeadingToolOutput::Retained)?
            }
            value => value,
        }
        .ok_or("rich result exceeds size limit")?;
        if host_error.is_none() || invalid_execution_park {
            self.stage_after_subject(task, docs, &args, admission, cancel)?;
        }
        if invalid_execution_park {
            let Outcome::Failed(reason) = outcome else {
                return Err("invalid execution park outcome".into());
            };
            docs.stage_nested_tool_failure(reason);
        }
        Ok(Step::Succeed(value))
    }

    fn after(
        &self,
        task: &Task,
        docs: &mut crate::document::TaskDocuments<'_>,
        admission: &AdmissionHandle<'_>,
        cancel: &pi_rs_core::CancellationToken,
    ) -> Result<Step, HookFenceError> {
        admission.replay_safe_durable_check(cancel)?;
        let stored = decode_after_checkpoint(&task.checkpoint().data)?;
        if stored.version != 1 {
            return Err("invalid after checkpoint version".into());
        }
        self.bounded_hook_arguments(&stored.arguments)?;
        if self.unavailable != (stored.host_error.as_deref() == Some("tool_unavailable")) {
            return Err("unavailable checkpoint identity mismatch".into());
        }
        if stored.invalid_execution_park && !self.uses_nested_invalid_park_after(task, admission) {
            return Err("invalid execution park checkpoint".into());
        }
        if stored.host_error.is_none() || stored.invalid_execution_park {
            self.validate_hook_arguments(&stored.arguments)?;
        }
        if stored.host_error.as_deref().is_some_and(|code| {
            !matches!(
                code,
                "blocked" | "invalid_arguments" | "invalid_park" | "tool_unavailable"
            )
        }) {
            return Err("invalid host result code".into());
        }
        let outcome = stored.outcome.as_ref().ok_or("missing completed outcome")?;
        if stored.host_error.is_some() && !matches!(outcome, Outcome::Failed(_)) {
            return Err("invalid host result outcome".into());
        }
        if !stored.diagnostics.is_empty()
            && (!self.block_results
                || stored.host_error.is_some()
                || !valid_reported_diagnostics(&stored.diagnostics)
                || !matches!(
                    outcome,
                    Outcome::Succeeded(_)
                        | Outcome::SucceededWithDetails { .. }
                        | Outcome::Structured { .. }
                        | Outcome::StructuredWithDetails { .. }
                ))
        {
            return Err("invalid after checkpoint diagnostics".into());
        }
        if self.block_results {
            return self.after_blocks(task, docs, admission, cancel, stored);
        }
        let outcome = stored.outcome.ok_or("missing completed outcome")?;
        let diagnostic_message = match &outcome {
            Outcome::Failed(reason) => reason.clone(),
            _ => String::new(),
        };
        let text = outcome.tool_content();
        let memo = HookMemo {
            admission,
            cancellation: cancel,
            failed: Mutex::new(None),
            signal_check: Mutex::new(None),
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| e.to_string())?;
        let value = runtime.block_on(async {
            let call = crate::extension::ToolCall { name: self.identity.spec.name.clone(), arguments: stored.arguments.clone() };
            let snapshot = serde_json::Value::Null; let ctx = crate::extension::Context { snapshot: &snapshot, memo: &memo };
            let selected = self.hook_registry()?;
            let operation = async {
                let (value, _) = selected.after_tool(&call, serde_json::Value::String(text.clone()), &ctx).await;
                let Some(code) = stored.host_error.as_deref() else { return Ok(value); };
                let output = value.as_str().unwrap_or(&text).to_owned();
                let diagnostic = crate::runtime::ToolDiagnostic { severity: crate::runtime::DiagnosticSeverity::Error, message: diagnostic_message.clone(), code: Some(code.into()) };
                let original = crate::extension::ToolResult { output, is_error: true, details: None, structured_output: None, attachments: vec![], diagnostics: vec![diagnostic.clone()] };
                let (result, _, _) = selected.after_tool_result(&call, original.clone(), &ctx).await;
                if !result.is_error || result.details.is_some() || result.structured_output.is_some() || !result.attachments.is_empty() || result.diagnostics != original.diagnostics {
                    return Err("unsupported host-result metadata replacement".to_string());
                }
                Ok(serde_json::Value::String(result.output))
            };
            tokio::select! { biased; _ = cancel.cancelled() => Err("after hook cancelled".to_string()), result = operation => result }
        });
        if cancel.is_cancelled() {
            return Err("after hook cancelled".into());
        }
        if let Some(error) = memo.failure() {
            return Err(
                if matches!(error, HookFenceError::WriteLockBusy)
                    || matches!(&error, HookFenceError::Other(reason) if reason == crate::task_scheduler::UNSAFE_ANCESTOR_BUSY)
                {
                    error
                } else {
                    "task-fenced hook memo failed".into()
                },
            );
        }
        memo.stage_signal_check(docs)?;
        let value = value?;
        admission.replay_safe_durable_check(cancel)?;
        let result = match value.as_str() {
            Some(output) if output != text => match outcome {
                Outcome::Succeeded(_) => Outcome::Succeeded(output.to_owned()),
                Outcome::SucceededWithDetails { details, .. } => Outcome::SucceededWithDetails {
                    output: output.to_owned(),
                    details,
                },
                Outcome::Failed(_) if stored.host_error.is_some() => Outcome::Failed(
                    output
                        .strip_prefix("Tool failed: ")
                        .unwrap_or(output)
                        .to_owned(),
                ),
                _ => return Err("non-text after replacement unsupported".into()),
            },
            _ => outcome,
        };
        let value = serde_json::to_value(result).map_err(|e| e.to_string())?;
        if serde_json::to_vec(&value).map_err(|e| e.to_string())?.len() > 65536 {
            return Err("hook result too large".into());
        }
        if stored.host_error.is_none() {
            self.stage_after_subject(task, docs, &stored.arguments, admission, cancel)?;
        }
        Ok(Step::Succeed(value))
    }
    fn restart_subject_arguments(&self, dispatch: &Task) -> Option<serde_json::Value> {
        let checkpoint = dispatch.checkpoint();
        let arguments = match checkpoint.phase.as_str() {
            "replay-safe-async-prepared" => {
                let stored: HookCheckpoint =
                    serde_json::from_value(checkpoint.data.clone()).ok()?;
                if stored.version != 1 || stored.outcome.is_some() || stored.host_error.is_some() {
                    return None;
                }
                stored.arguments
            }
            "replay-safe-async-wait" if parked_task_woke(dispatch) => {
                let stored: ParkCheckpoint =
                    serde_json::from_value(checkpoint.data.clone()).ok()?;
                if !matches!(stored.version, 1 | 2)
                    || (stored.version == 2 && stored.park_attempt.is_none_or(|id| id.is_nil()))
                {
                    return None;
                }
                stored.arguments
            }
            _ => return None,
        };
        self.validate_hook_arguments(&arguments).ok()?;
        Some(arguments)
    }

    fn run_with_restart_cleanup(
        &self,
        task: &Task,
        admission: &AdmissionHandle<'_>,
    ) -> Result<Step, String> {
        if !self.block_results
            || !self
                .identity
                .matches(self.tool.as_ref(), &self.implementation, self.version)
        {
            return Err("restart hook identity changed".into());
        }
        if let Some(value) = admission.restart_hook_receipt(self, None, None)? {
            super::validate_restart_after_result(&value)?;
            return Ok(Step::Succeed(serde_json::Value::Null));
        }
        let args = match task.checkpoint().phase.as_str() {
            "initial" | "replay-safe-async-hook-gate" => task.input().clone(),
            "replay-safe-async-prepared" => {
                serde_json::from_value::<HookCheckpoint>(task.checkpoint().data.clone())
                    .map_err(|_| "invalid hook checkpoint")?
                    .arguments
            }
            "replay-safe-async-wait" => {
                serde_json::from_value::<ParkCheckpoint>(task.checkpoint().data.clone())
                    .map_err(|_| "invalid park checkpoint")?
                    .arguments
            }
            _ => return Err("unsupported restart checkpoint".into()),
        };
        self.bounded_hook_arguments(&args)?;
        let gate = crate::runtime::ToolDiagnostic {
            severity: crate::runtime::DiagnosticSeverity::Error,
            code: Some("restart_limit".into()),
            message: "Tool exceeded its restart limit; external effects may be unknown".into(),
        };
        let initial = crate::extension::ToolBlockResult {
            output: vec![serde_json::json!({"type":"text","text":gate.message})],
            diagnostics: vec![gate.clone()],
            extra: [("isError".into(), serde_json::json!(true))]
                .into_iter()
                .collect(),
        };
        let memo = AbortMemo(std::sync::atomic::AtomicBool::new(false));
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| e.to_string())?;
        let result = rt.block_on(async {
            let call = crate::extension::ToolCall {
                name: self.identity.spec.name.clone(),
                arguments: args,
            };
            let snapshot = serde_json::Value::Null;
            let ctx = crate::extension::Context {
                snapshot: &snapshot,
                memo: &memo,
            };
            let (value, reports) = self
                .hook_registry()?
                .after_tool_blocks(
                    &call,
                    initial,
                    matches!(task.owner(), crate::task::TaskOwner::Task(_)),
                    &ctx,
                )
                .await?;
            if !reports.is_empty() {
                return Err("restart hook failed".to_string());
            }
            Ok(value)
        })?;
        if memo.0.load(std::sync::atomic::Ordering::Acquire) {
            return Err("restart hook used unavailable memo".into());
        }
        validate_content_hook_result(&result, Some(&gate), false)?;
        let value = serde_json::to_value(DurableTaskResult::Rich {
            task_content_v1: result,
        })
        .map_err(|e| e.to_string())?;
        super::validate_restart_after_result(&value)?;
        #[cfg(test)]
        if let Some(dir) = std::env::var_os("PI_TEST_RESTART_STALE_LEASE") {
            if !admission.test_restart_stale_lease(self, &value) {
                return Err("stale restart lease accepted".into());
            }
            std::fs::write(
                std::path::PathBuf::from(dir).join("restart-stale-rejected"),
                b"yes",
            )
            .map_err(|e| e.to_string())?;
        }
        if !self
            .identity
            .matches(self.tool.as_ref(), &self.implementation, self.version)
        {
            return Err("restart hook identity changed during execution".into());
        }
        let dispatch = admission.restart_subject_dispatch();
        let subject = if let Some(dispatch) = dispatch.as_ref()
            && let Some(arguments) = self.restart_subject_arguments(dispatch)
        {
            let subject = self.nested_subject(task, &arguments);
            if !self
                .identity
                .matches(self.tool.as_ref(), &self.implementation, self.version)
            {
                return Err("restart hook identity changed during subject computation".into());
            }
            subject.map(|subject| (dispatch, subject))
        } else {
            None
        };
        admission.restart_hook_receipt(
            self,
            Some(&value),
            subject
                .as_ref()
                .map(|(dispatch, subject)| (*dispatch, self.identity.spec.name.as_str(), subject)),
        )?;
        #[cfg(test)]
        {
            let hook = restart_receipt_hooks().lock().unwrap().remove(&task.id());
            if let Some(hook) = hook {
                hook();
            }
        }
        #[cfg(test)]
        if let Some(dir) = std::env::var_os("PI_TEST_RESTART_AFTER_RECEIPT") {
            std::fs::write(
                std::path::PathBuf::from(dir).join("restart-receipt"),
                b"ready",
            )
            .unwrap();
            loop {
                std::thread::park();
            }
        }
        Ok(Step::Succeed(serde_json::Value::Null))
    }
}

impl Handler for Executor {
    fn conversation_cancel_dispatch_enabled(&self) -> bool {
        self._conversation_cancel
            .as_ref()
            .is_some_and(|(_, _, enabled, _)| *enabled)
    }
    fn conversation_woken_cancel_enabled(&self) -> bool {
        self._conversation_cancel
            .as_ref()
            .is_some_and(|(_, _, enabled, woken)| *enabled && *woken)
    }
    fn conversation_cleanup_identity_lease(
        &self,
    ) -> Result<crate::nested_identity::IdentityLease, crate::nested_identity::LeaseFailure> {
        let expected = self
            .conversation_identity
            .as_deref()
            .ok_or(crate::nested_identity::LeaseFailure::Mismatch)?;
        if self._conversation_cancel.is_none() {
            return Err(crate::nested_identity::LeaseFailure::Mismatch);
        }
        let tool: Arc<dyn Tool> = self.tool.clone();
        let lease = crate::nested_identity::checked_lease(&tool, expected)?;
        if !self
            .identity
            .matches(self.tool.as_ref(), &self.implementation, self.version)
        {
            return Err(crate::nested_identity::LeaseFailure::Mismatch);
        }
        Ok(lease)
    }
    fn nested_cutoff_subject(
        &self,
        task: &Task,
        arguments: &serde_json::Value,
    ) -> Option<pi_rs_core::NestedToolSubject> {
        if !self
            .identity
            .matches(self.tool.as_ref(), &self.implementation, self.version)
            || !arguments.is_object()
            || !jsonschema::validator_for(&self.identity.spec.parameters)
                .is_ok_and(|schema| schema.is_valid(arguments))
        {
            return None;
        }
        self.nested_subject(task, arguments)
    }

    fn requires_park_cancel_claim(&self) -> bool {
        self.park_cancel.is_some()
    }
    fn woken_cleanup_identity_lease(
        &self,
    ) -> Result<
        tokio::sync::OwnedRwLockReadGuard<Option<String>>,
        crate::nested_identity::LeaseFailure,
    > {
        let expected = self
            .woken_identity
            .as_deref()
            .ok_or(crate::nested_identity::LeaseFailure::Mismatch)?;
        let tool: Arc<dyn Tool> = self.tool.clone();
        let lease = crate::nested_identity::checked_lease(&tool, expected)?;
        if !self
            .identity
            .matches(self.tool.as_ref(), &self.implementation, self.version)
        {
            return Err(crate::nested_identity::LeaseFailure::Mismatch);
        }
        Ok(lease)
    }
    fn run(&self, _: &Task) -> Result<Step, String> {
        Err("driver reservation required".into())
    }
    fn run_abort_with_retained_result(
        &self,
        task: &Task,
        admission: &AdmissionHandle<'_>,
        _cancellation: Option<&pi_rs_core::CancellationToken>,
    ) -> Result<crate::task_scheduler::AbortRun, String> {
        let mut retained = None;
        let result = (|| -> Result<Step, String> {
            if task.holds_restart_cleanup() {
                return self.run_with_restart_cleanup(task, admission);
            }
            if admission.is_conversation_checkpointable() && self._conversation_cancel.is_some() {
                let identity_tool: Arc<dyn Tool> = self.tool.clone();
                let expected = self
                    .conversation_identity
                    .as_deref()
                    .ok_or("missing conversation cancel identity")?;
                let _identity_lease =
                    crate::nested_identity::checked_lease(&identity_tool, expected).map_err(
                        |_| "conversation cancel identity unavailable; reconciliation required",
                    )?;
                if !self
                    .identity
                    .matches(self.tool.as_ref(), &self.implementation, self.version)
                {
                    return Err("conversation cancel tool identity changed".into());
                }
                let (_, cancel, enabled, woken) = self
                    ._conversation_cancel
                    .as_ref()
                    .ok_or("missing cancel registration")?;
                let selection_start = admission.conversation_selection_start_lease(self)?;
                #[cfg(test)]
                if task.woken_interrupted_attempt().is_some()
                    && std::env::var_os("PI_TEST_WOKEN_REAL").is_none()
                    && let Some(dir) = std::env::var_os("PI_TEST_WOKEN_START_DIR")
                {
                    let claim = admission.record_conversation_woken_claim(
                        self,
                        &_identity_lease,
                        expected,
                        cancel.conversation_cancel_policy(),
                    )?;
                    let start = if matches!(task.owner(), crate::task::TaskOwner::Task(_)) {
                        let (conversation, start) =
                            admission.nested_conversation_callback_start_lease()?;
                        if conversation != claim.conversation {
                            return Err("nested conversation changed".into());
                        }
                        start
                    } else {
                        admission.conversation_callback_start_lease()?
                    };
                    let marker = admission.record_woken_conversation_start_markers(
                        self,
                        &claim,
                        &_identity_lease,
                        expected,
                        cancel.conversation_cancel_policy(),
                        &[],
                    )?;
                    std::fs::write(std::path::Path::new(&dir).join("woken-start.tmp"), &marker)
                        .map_err(|e| e.to_string())?;
                    std::fs::rename(
                        std::path::Path::new(&dir).join("woken-start.tmp"),
                        std::path::Path::new(&dir).join("woken-start"),
                    )
                    .map_err(|e| e.to_string())?;
                    if std::env::var_os("PI_TEST_WOKEN_DISPATCH").is_some() {
                        let stored: ParkCheckpoint =
                            serde_json::from_value(task.checkpoint().data.clone())
                                .map_err(|_| "invalid woken cancel checkpoint")?;
                        let runtime = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .map_err(|e| e.to_string())?;
                        let cancellation = pi_rs_core::CancellationToken::new();
                        runtime.block_on(durable_store::controls::with_callback_context(
                            claim.conversation,
                            task.id(),
                            marker.clone(),
                            async {
                                let scope = durable_store::controls::CallbackScope::current()
                                    .ok_or("missing callback scope")?;
                                let future = cancel.cancel_scoped(
                                    stored.arguments,
                                    stored.checkpoint,
                                    ToolContext {
                                        operation_id: task.id(),
                                        cancellation: cancellation.clone(),
                                    },
                                    scope,
                                );
                                let mut future = std::pin::pin!(future);
                                let mut leases = Some((start, selection_start));
                                tokio::time::timeout(
                                    std::time::Duration::from_secs(30),
                                    std::future::poll_fn(|cx| match leases.take() {
                                        Some((lease, Some(selection))) => {
                                            selection.poll_first(lease, future.as_mut(), cx)
                                        }
                                        Some((lease, None)) => {
                                            lease.poll_first(future.as_mut(), cx)
                                        }
                                        None => future.as_mut().poll(cx),
                                    }),
                                )
                                .await
                                .map_err(|_| "woken callback timeout")?
                            },
                        ))?;
                        let (after_result, check) = if std::env::var_os("PI_TEST_WOKEN_MEMO")
                            .is_some()
                        {
                            let (_snapshot, check) =
                                admission.conversation_cancel_hook_snapshot()?;
                            let memo = ConversationAbortMemo {
                                admission,
                                handler: self,
                                claim: ConversationAbortClaim::Woken(&claim),
                                nested: false,
                                identity: &_identity_lease,
                                expected_identity: expected,
                                marker: &marker,
                                snapshot: &check,
                                failed: Mutex::new(false),
                            };
                            assert_eq!(
                                memo.access("woken-test", Some(serde_json::json!("saved")))?,
                                Some(serde_json::json!("saved"))
                            );
                            let result = DurableTaskResult::Rich {
                                task_content_v1: crate::extension::ToolBlockResult {
                                    output: vec![serde_json::json!({"type":"text","text":"after"})],
                                    diagnostics: vec![crate::runtime::ToolDiagnostic {
                                        severity: crate::runtime::DiagnosticSeverity::Error,
                                        code: Some("aborted".into()),
                                        message: "Tool was aborted".into(),
                                    }],
                                    extra: [("isError".into(), serde_json::json!(true))]
                                        .into_iter()
                                        .collect(),
                                },
                            };
                            (
                                Some(serde_json::to_value(result).map_err(|e| e.to_string())?),
                                Some(check),
                            )
                        } else {
                            (None, None)
                        };
                        let receipt = crate::task_scheduler::WokenConversationCancelReceipt {
                            version: if after_result.is_some() { 2 } else { 1 },
                            claim: claim.clone(),
                            result: "callback returned".into(),
                            snapshot_version: check.as_ref().and_then(|c| match c.expected {
                                durable_store::Expected::Version(v) => Some(v),
                                _ => None,
                            }),
                            after_result,
                            nested_subject: None,
                        };
                        admission
                            .store_woken_conversation_cancel_completion(
                                self,
                                &receipt,
                                &_identity_lease,
                                expected,
                                &marker,
                                check.as_ref(),
                                false,
                            )
                            .map_err(|e| e.to_string())?;
                        std::fs::write(
                            std::path::Path::new(&dir).join("woken-receipt.tmp"),
                            b"saved",
                        )
                        .map_err(|e| e.to_string())?;
                        std::fs::rename(
                            std::path::Path::new(&dir).join("woken-receipt.tmp"),
                            std::path::Path::new(&dir).join("woken-receipt"),
                        )
                        .map_err(|e| e.to_string())?;
                    } else {
                        let _leases = (start, selection_start);
                        loop {
                            std::thread::park();
                        }
                    }
                    loop {
                        std::thread::park();
                    }
                }
                if *woken && task.woken_interrupted_attempt().is_some() {
                    let stored: ParkCheckpoint =
                        serde_json::from_value(task.checkpoint().data.clone())
                            .map_err(|_| "invalid woken cancel checkpoint")?;
                    if stored.version != 2
                        || stored.park_attempt.is_none()
                        || !stored.arguments.is_object()
                        || !jsonschema::validator_for(&self.identity.spec.parameters)
                            .is_ok_and(|schema| schema.is_valid(&stored.arguments))
                    {
                        return Err(
                            "unsupported woken cancel checkpoint; reconciliation required".into(),
                        );
                    }
                    let after_arguments = stored.arguments.clone();
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .map_err(|e| e.to_string())?;
                    let claim = admission.record_conversation_woken_claim(
                        self,
                        &_identity_lease,
                        expected,
                        cancel.conversation_cancel_policy(),
                    )?;
                    let nested = matches!(task.owner(), crate::task::TaskOwner::Task(_));
                    #[cfg(feature = "experimental-graph-revision")]
                    let (owned_ids, owned_leases) = admission.woken_owned_start_leases()?;
                    #[cfg(not(feature = "experimental-graph-revision"))]
                    let (owned_ids, owned_leases): (
                        Vec<uuid::Uuid>,
                        Vec<durable_store::controls::CallbackStartLease>,
                    ) = (vec![], vec![]);
                    let start = if nested {
                        let (conversation, start) =
                            admission.nested_conversation_callback_start_lease()?;
                        if conversation != claim.conversation {
                            return Err("woken cancel conversation changed".into());
                        }
                        start
                    } else {
                        admission.conversation_callback_start_lease()?
                    };
                    let graph_start_boundary = admission.graph_start_boundary()?;
                    let bounded_admission =
                        admission.with_graph_start_boundary(graph_start_boundary);
                    let admission = &bounded_admission;
                    let marker = admission.record_woken_conversation_start_markers(
                        self,
                        &claim,
                        &_identity_lease,
                        expected,
                        cancel.conversation_cancel_policy(),
                        &owned_ids,
                    )?;
                    #[cfg(test)]
                    crate::task_scheduler::report_conversation_start_result(task.id());
                    let cancellation = pi_rs_core::CancellationToken::new();
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        runtime.block_on(durable_store::controls::with_callback_context(
                            claim.conversation,
                            task.id(),
                            marker.clone(),
                            async {
                                let scope = durable_store::controls::CallbackScope::current()
                                    .expect("callback scope installed");
                                let future = cancel.cancel_scoped(
                                    stored.arguments,
                                    stored.checkpoint,
                                    ToolContext {
                                        operation_id: task.id(),
                                        cancellation: cancellation.clone(),
                                    },
                                    scope,
                                );
                                let mut future = std::pin::pin!(future);
                                let mut starts = owned_leases;
                                starts.push(start);
                                let mut leases = Some((starts, selection_start));
                                tokio::time::timeout(
                                    std::time::Duration::from_secs(30),
                                    std::future::poll_fn(|cx| match leases.take() {
                                        Some((leases, Some(selection))) => {
                                            selection.poll_first_many(leases, future.as_mut(), cx)
                                        }
                                        Some((leases, None)) => {
                                            durable_store::controls::CallbackStartLease::poll_first_many(leases, future.as_mut(), cx)
                                        }
                                        None => future.as_mut().poll(cx),
                                    }),
                                )
                                .await
                            },
                        ))
                    }));
                    cancellation.cancel();
                    if !matches!(result, Ok(Ok(Ok(())))) {
                        admission.retire_woken_conversation_cancel_unknown(
                            &claim,
                            &_identity_lease,
                            expected,
                            &marker,
                        )?;
                        return Err(
                            "woken cancellation outcome unknown; reconciliation required".into(),
                        );
                    }
                    let final_abort = task.is_final_abort_attempt();
                    let skip_after = self.block_results && final_abort;
                    let after = if self.block_results && !skip_after {
                        (if nested {
                            admission.nested_conversation_cancel_hook_snapshot()
                        } else {
                            admission.conversation_cancel_hook_snapshot()
                        })
                        .and_then(|(snapshot, check)| {
                            let memo = ConversationAbortMemo {
                                admission,
                                handler: self,
                                claim: ConversationAbortClaim::Woken(&claim),
                                nested,
                                identity: &_identity_lease,
                                expected_identity: expected,
                                marker: &marker,
                                snapshot: &check,
                                failed: Mutex::new(false),
                            };
                            self.conversation_cancel_after_result(
                                task,
                                after_arguments.clone(),
                                snapshot,
                                &memo,
                            )
                            .map(|result| (result, check))
                        })
                    } else {
                        Err("no selected after".into())
                    };
                    let (after_result, snapshot) = match after {
                        Ok((result, check)) => (Some(result), Some(check)),
                        Err(_) => (None, None),
                    };
                    let mut receipt = crate::task_scheduler::WokenConversationCancelReceipt {
                        version: if after_result.is_some() { 2 } else { 1 },
                        claim: claim.clone(),
                        result: "callback returned".into(),
                        snapshot_version: snapshot.as_ref().and_then(|c| match c.expected {
                            durable_store::Expected::Version(v) => Some(v),
                            _ => None,
                        }),
                        nested_subject: None,
                        after_result,
                    };
                    let reservation = if nested && let Some(check) = snapshot.as_ref() {
                        admission
                            .reserve_woken_conversation_cancel_subject(
                                self,
                                &receipt,
                                &_identity_lease,
                                expected,
                                &marker,
                                check,
                            )
                            .map(|()| {
                                receipt.nested_subject =
                                    self.nested_subject(task, &after_arguments);
                            })
                    } else {
                        Ok(())
                    };
                    let graph_start_boundary =
                        admission.cancel_receipt_boundary(graph_start_boundary, final_abort)?;
                    let receipt_admission =
                        admission.with_graph_start_boundary(graph_start_boundary);
                    let saved = reservation.and_then(|()| {
                        receipt_admission.store_woken_conversation_cancel_completion(
                            self,
                            &receipt,
                            &_identity_lease,
                            expected,
                            &marker,
                            snapshot.as_ref(),
                            final_abort,
                        )
                    });
                    if let Err(error) = saved {
                        if snapshot.is_some()
                            || skip_after
                            || final_abort && matches!(error, HookFenceError::WriteLockBusy)
                        {
                            let state = match error {
                                crate::task_scheduler::HookFenceError::WriteLockBusy => {
                                    crate::task_scheduler::KnownCancelCommitState::Busy
                                }
                                crate::task_scheduler::HookFenceError::Conflict => {
                                    crate::task_scheduler::KnownCancelCommitState::Stale
                                }
                                _ => crate::task_scheduler::KnownCancelCommitState::Uncertain,
                            };
                            retained = Some(crate::task_scheduler::AbortRun::KnownWokenCancel(
                                crate::task_scheduler::KnownWokenCancel::new(
                                    receipt,
                                    snapshot,
                                    marker,
                                    _identity_lease,
                                    state,
                                    graph_start_boundary,
                                ),
                            ));
                            return Ok(Step::Succeed(serde_json::Value::Null));
                        }
                        admission.retire_woken_conversation_cancel_unknown(
                            &claim,
                            &_identity_lease,
                            expected,
                            &marker,
                        )?;
                        return Err(
                            "woken cancellation receipt uncertain; reconciliation required".into(),
                        );
                    }
                    #[cfg(test)]
                    crate::task_scheduler::report_conversation_receipt_saved(task.id());
                    #[cfg(test)]
                    if let Some(dir) = std::env::var_os("PI_TEST_WOKEN_HOLD_AFTER_RECEIPT") {
                        std::fs::write(
                            std::path::Path::new(&dir).join("woken-receipt.tmp"),
                            b"saved",
                        )
                        .map_err(|e| e.to_string())?;
                        std::fs::rename(
                            std::path::Path::new(&dir).join("woken-receipt.tmp"),
                            std::path::Path::new(&dir).join("woken-receipt"),
                        )
                        .map_err(|e| e.to_string())?;
                        loop {
                            std::thread::park();
                        }
                    }
                    // Cleanup does not turn the interrupted Tool's outcome into a
                    // known result. Preserve the receipt for reconciliation.
                    return Err("interrupted woken execution; reconciliation required".into());
                }
                #[cfg(test)]
                if crate::task_scheduler::take_test_nested_claim(task.id()) {
                    let claim = admission.record_nested_conversation_park_claim(
                        self,
                        cancel.conversation_cancel_policy(),
                        &_identity_lease,
                        expected,
                    )?;
                    let real_callback = crate::task_scheduler::take_test_nested_callback(task.id());
                    let start = if real_callback {
                        Some(admission.nested_conversation_callback_start_lease()?)
                    } else {
                        None
                    };
                    let marker = admission.record_nested_conversation_start_markers(
                        self,
                        claim.claim_id,
                        &_identity_lease,
                        expected,
                        cancel.conversation_cancel_policy(),
                    )?;
                    let mut after_arguments = None;
                    let result = if let Some((conversation, start)) = start {
                        let stored: ParkCheckpoint =
                            serde_json::from_value(task.checkpoint().data.clone())
                                .map_err(|_| "invalid park")?;
                        after_arguments = Some(stored.arguments.clone());
                        let rt = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .map_err(|e| e.to_string())?;
                        let cancellation = pi_rs_core::CancellationToken::new();
                        rt.block_on(durable_store::controls::with_callback_context(
                            conversation,
                            task.id(),
                            marker.clone(),
                            async {
                                let scope = durable_store::controls::CallbackScope::current()
                                    .ok_or("missing scope")?;
                                let future = cancel.cancel_scoped(
                                    stored.arguments,
                                    stored.checkpoint,
                                    ToolContext {
                                        operation_id: task.id(),
                                        cancellation,
                                    },
                                    scope,
                                );
                                let mut future = std::pin::pin!(future);
                                let mut lease = Some((start, selection_start));
                                tokio::time::timeout(
                                    std::time::Duration::from_secs(10),
                                    std::future::poll_fn(|cx| match lease.take() {
                                        Some((lease, Some(selection))) => {
                                            selection.poll_first(lease, future.as_mut(), cx)
                                        }
                                        Some((lease, None)) => {
                                            lease.poll_first(future.as_mut(), cx)
                                        }
                                        None => future.as_mut().poll(cx),
                                    }),
                                )
                                .await
                                .map_err(|_| "callback timed out")?
                            },
                        ))?;
                        "callback returned"
                    } else {
                        "test evidence only"
                    };
                    let (after_result, snapshot_check) = if self.block_results && real_callback {
                        let (snapshot, check) =
                            admission.nested_conversation_cancel_hook_snapshot()?;
                        let memo = ConversationAbortMemo {
                            admission,
                            handler: self,
                            claim: ConversationAbortClaim::Parked(&claim),
                            identity: &_identity_lease,
                            expected_identity: expected,
                            marker: &marker,
                            snapshot: &check,
                            nested: true,
                            failed: Mutex::new(false),
                        };
                        let result = self.conversation_cancel_after_result(
                            task,
                            after_arguments.ok_or("missing arguments")?,
                            snapshot,
                            &memo,
                        )?;
                        (Some(result), Some(check))
                    } else {
                        (None, None)
                    };
                    let receipt = crate::task_scheduler::ConversationCancelReceipt {
                        version: if after_result.is_some() { 2 } else { 1 },
                        claim,
                        result: result.into(),
                        after_result,
                        nested_subject: None,
                        abort_result: None,
                    };
                    if let Some(check) = snapshot_check.as_ref() {
                        if admission
                            .store_conversation_cancel_completion(
                                self,
                                &receipt,
                                &_identity_lease,
                                expected,
                                b"wrong-marker",
                                Some(check),
                                true,
                            )
                            .is_ok()
                        {
                            return Err("substituted nested marker accepted".into());
                        }
                        admission
                            .store_conversation_cancel_completion(
                                self,
                                &receipt,
                                &_identity_lease,
                                expected,
                                &marker,
                                Some(check),
                                true,
                            )
                            .map_err(|e| e.to_string())?;
                    } else {
                        if admission
                            .store_nested_conversation_cancel_receipt_and_retire(
                                self,
                                &receipt,
                                &_identity_lease,
                                expected,
                                b"wrong-marker",
                            )
                            .is_ok()
                        {
                            return Err("substituted nested marker accepted".into());
                        }
                        admission.store_nested_conversation_cancel_receipt_and_retire(
                            self,
                            &receipt,
                            &_identity_lease,
                            expected,
                            &marker,
                        )?;
                    }
                    if crate::task_scheduler::take_test_nested_success(task.id()) {
                        return Ok(Step::Succeed(serde_json::Value::Null));
                    }
                    return Err("nested claim probe complete; reconciliation required".into());
                }
                let nested = matches!(task.owner(), crate::task::TaskOwner::Task(_));
                let _claim = if nested {
                    admission.record_nested_conversation_park_claim(
                        self,
                        cancel.conversation_cancel_policy(),
                        &_identity_lease,
                        expected,
                    )?
                } else {
                    admission
                        .record_conversation_park_claim(self, cancel.conversation_cancel_policy())?
                };
                #[cfg(test)]
                if crate::task_scheduler::take_test_conversation_start(task.id()) {
                    let result = admission.record_conversation_start_markers(
                        self,
                        _claim.claim_id,
                        &_identity_lease,
                        expected,
                        cancel.conversation_cancel_policy(),
                    );
                    if crate::task_scheduler::take_test_conversation_finish(task.id()) {
                        let marker = result?;
                        let receipt = crate::task_scheduler::ConversationCancelReceipt {
                            version: 1,
                            claim: _claim.clone(),
                            result: "test evidence only".into(),
                            after_result: None,
                            nested_subject: None,
                            abort_result: None,
                        };
                        // A substituted marker must not write a receipt or remove either marker.
                        if admission
                            .store_conversation_cancel_receipt_and_retire(
                                self,
                                &receipt,
                                &_identity_lease,
                                expected,
                                b"substituted",
                            )
                            .is_ok()
                        {
                            return Err("substituted marker accepted".into());
                        }
                        let finish = admission.store_conversation_cancel_receipt_and_retire(
                            self,
                            &receipt,
                            &_identity_lease,
                            expected,
                            &marker,
                        );
                        crate::task_scheduler::report_conversation_start_result(task.id());
                        finish?;
                        return Err("test receipt evidence only; callback remains disabled".into());
                    }
                    if let Err(error) = result {
                        crate::task_scheduler::report_conversation_start_result(task.id());
                        return Err(error);
                    }
                    let duplicate = admission
                        .record_conversation_start_markers(
                            self,
                            _claim.claim_id,
                            &_identity_lease,
                            expected,
                            cancel.conversation_cancel_policy(),
                        )
                        .is_ok();
                    // Retire the first markers only after the duplicate probe.
                    crate::task_scheduler::report_conversation_start_result(task.id());
                    if duplicate {
                        return Err("duplicate start markers accepted".into());
                    }
                    return Err("test start evidence only; callback remains disabled".into());
                }
                #[cfg(test)]
                if crate::task_scheduler::take_test_conversation_receipt(task.id()) {
                    // A successful claim is single-use even when the same live
                    // attempt tries to acquire it again before any callback runs.
                    if admission
                        .record_conversation_park_claim(self, cancel.conversation_cancel_policy())
                        .is_ok()
                    {
                        return Err("duplicate conversation cancel claim accepted".into());
                    }
                    let receipt = crate::task_scheduler::ConversationCancelReceipt {
                        version: 1,
                        claim: _claim.clone(),
                        result: "test evidence only".into(),
                        after_result: None,
                        nested_subject: None,
                        abort_result: None,
                    };
                    if admission
                        .read_live_conversation_cancel_receipt(
                            self,
                            _claim.claim_id,
                            &_identity_lease,
                            expected,
                        )?
                        .is_some()
                    {
                        return Err("unexpected pre-existing receipt".into());
                    }
                    admission.store_conversation_cancel_receipt(
                        self,
                        &receipt,
                        &_identity_lease,
                        expected,
                    )?;
                    admission.store_conversation_cancel_receipt(
                        self,
                        &receipt,
                        &_identity_lease,
                        expected,
                    )?;
                    if admission.read_live_conversation_cancel_receipt(
                        self,
                        _claim.claim_id,
                        &_identity_lease,
                        expected,
                    )? != Some(receipt.clone())
                    {
                        return Err("receipt read mismatch".into());
                    }
                    if admission
                        .read_live_conversation_cancel_receipt(
                            self,
                            uuid::Uuid::new_v4(),
                            &_identity_lease,
                            expected,
                        )
                        .is_ok()
                    {
                        return Err("foreign claim accepted".into());
                    }
                    let mut foreign = receipt.clone();
                    foreign.claim.attempt = uuid::Uuid::new_v4();
                    if admission
                        .store_conversation_cancel_receipt(
                            self,
                            &foreign,
                            &_identity_lease,
                            expected,
                        )
                        .is_ok()
                    {
                        return Err("foreign attempt accepted".into());
                    }
                }
                if !enabled {
                    return Err(
                        "conversation cancel callback is not enabled; reconciliation required"
                            .into(),
                    );
                }
                let stored: ParkCheckpoint = serde_json::from_value(task.checkpoint().data.clone())
                    .map_err(|_| "invalid parked cancel checkpoint")?;
                if stored.version != 2
                    || stored.park_attempt.is_none()
                    || !stored.arguments.is_object()
                    || !jsonschema::validator_for(&self.identity.spec.parameters)
                        .is_ok_and(|schema| schema.is_valid(&stored.arguments))
                {
                    return Err("unsupported parked cancel checkpoint".into());
                }
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| e.to_string())?;
                let after_arguments = stored.arguments.clone();
                let (conversation, start) = if nested {
                    admission.nested_conversation_callback_start_lease()?
                } else {
                    let crate::task::TaskOwner::Conversation(id) = task.owner() else {
                        unreachable!()
                    };
                    (*id, admission.conversation_callback_start_lease()?)
                };
                let graph_start_boundary = admission.graph_start_boundary()?;
                let bounded_admission = admission.with_graph_start_boundary(graph_start_boundary);
                let admission = &bounded_admission;
                let marker_result = if nested {
                    admission.record_nested_conversation_start_markers(
                        self,
                        _claim.claim_id,
                        &_identity_lease,
                        expected,
                        cancel.conversation_cancel_policy(),
                    )
                } else {
                    admission.record_conversation_start_markers(
                        self,
                        _claim.claim_id,
                        &_identity_lease,
                        expected,
                        cancel.conversation_cancel_policy(),
                    )
                };
                #[cfg(test)]
                crate::task_scheduler::report_conversation_start_result(task.id());
                let marker = marker_result?;
                let cancellation = pi_rs_core::CancellationToken::new();
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    runtime.block_on(durable_store::controls::with_callback_context(
                        conversation,
                        task.id(),
                        marker.clone(),
                        async {
                            let scope = durable_store::controls::CallbackScope::current()
                                .expect("callback scope installed");
                            let future = cancel.cancel_scoped(
                                stored.arguments,
                                stored.checkpoint,
                                ToolContext {
                                    operation_id: task.id(),
                                    cancellation: cancellation.clone(),
                                },
                                scope,
                            );
                            let mut future = std::pin::pin!(future);
                            let mut start = Some((start, selection_start));
                            tokio::time::timeout(
                                std::time::Duration::from_secs(30),
                                std::future::poll_fn(|cx| match start.take() {
                                    Some((lease, Some(selection))) => {
                                        selection.poll_first(lease, future.as_mut(), cx)
                                    }
                                    Some((lease, None)) => lease.poll_first(future.as_mut(), cx),
                                    None => future.as_mut().poll(cx),
                                }),
                            )
                            .await
                        },
                    ))
                }));
                cancellation.cancel();
                if !matches!(result, Ok(Ok(Ok(())))) {
                    if nested {
                        admission.retire_nested_conversation_cancel_unknown(
                            &_claim,
                            &_identity_lease,
                            expected,
                            &marker,
                        )?;
                    } else {
                        admission.retire_conversation_cancel_unknown(
                            &_claim,
                            &_identity_lease,
                            expected,
                            &marker,
                        )?;
                    }
                    return Err(
                        "conversation cancel outcome unknown; reconciliation required".into(),
                    );
                }
                // Keep the at-most-once callback and its fences on the final
                // abort attempt, but leave out the selected hook and subject.
                let skip_after = self.block_results && task.is_final_abort_attempt();
                let (after_result, snapshot_check) = if self.block_results && !skip_after {
                    let after = (if nested {
                        admission.nested_conversation_cancel_hook_snapshot()
                    } else {
                        admission.conversation_cancel_hook_snapshot()
                    })
                    .and_then(|(snapshot, check)| {
                        let memo = ConversationAbortMemo {
                            admission,
                            handler: self,
                            claim: ConversationAbortClaim::Parked(&_claim),
                            identity: &_identity_lease,
                            expected_identity: expected,
                            marker: &marker,
                            snapshot: &check,
                            nested,
                            failed: Mutex::new(false),
                        };
                        self.conversation_cancel_after_result(
                            task,
                            after_arguments.clone(),
                            snapshot,
                            &memo,
                        )
                        .map(|result| (result, check))
                    });
                    match after {
                        Ok((result, check)) => (Some(result), Some(check)),
                        Err(error) => {
                            let receipt = crate::task_scheduler::ConversationCancelReceipt {
                                version: 1,
                                claim: _claim.clone(),
                                result: "callback returned".into(),
                                after_result: None,
                                nested_subject: None,
                                abort_result: None,
                            };
                            let saved = if nested {
                                admission.store_nested_conversation_cancel_receipt_and_retire(
                                    self,
                                    &receipt,
                                    &_identity_lease,
                                    expected,
                                    &marker,
                                )
                            } else {
                                admission.store_conversation_cancel_receipt_and_retire(
                                    self,
                                    &receipt,
                                    &_identity_lease,
                                    expected,
                                    &marker,
                                )
                            };
                            if saved.is_err() {
                                if nested {
                                    admission.retire_nested_conversation_cancel_unknown(
                                        &_claim,
                                        &_identity_lease,
                                        expected,
                                        &marker,
                                    )?;
                                } else {
                                    admission.retire_conversation_cancel_unknown(
                                        &_claim,
                                        &_identity_lease,
                                        expected,
                                        &marker,
                                    )?;
                                }
                            }
                            return Err(format!(
                                "conversation cancel after hook incomplete; reconciliation required: {error}"
                            ));
                        }
                    }
                } else {
                    (None, None)
                };
                let abort_result = if skip_after {
                    let mut gate = cancelled_tool_diagnostic();
                    gate.message = bounded_diagnostic(&format!(
                        "Tool {} was aborted",
                        self.identity.spec.name
                    ));
                    let (mut result, truncation) = cancelled_tool_content(task, admission, &gate)?;
                    // Match the canonical diagnostic used by receipt readers.
                    *result.diagnostics.last_mut().expect("abort diagnostic") =
                        cancelled_tool_diagnostic();
                    result.diagnostics.extend(truncation);
                    Some(
                        serde_json::to_value(DurableTaskResult::Rich {
                            task_content_v1: result,
                        })
                        .map_err(|e| e.to_string())?,
                    )
                } else {
                    None
                };
                let receipt = crate::task_scheduler::ConversationCancelReceipt {
                    version: if skip_after {
                        3
                    } else if after_result.is_some() {
                        2
                    } else {
                        1
                    },
                    claim: _claim,
                    result: "callback returned".into(),
                    nested_subject: self.nested_subject(task, &after_arguments),
                    after_result,
                    abort_result,
                };
                let final_unhooked_abort = receipt.is_final_unhooked_completion(task);
                let graph_start_boundary = admission.cancel_receipt_boundary(
                    graph_start_boundary,
                    skip_after || final_unhooked_abort,
                )?;
                let receipt_admission = admission.with_graph_start_boundary(graph_start_boundary);
                let saved = receipt_admission.store_conversation_cancel_completion(
                    self,
                    &receipt,
                    &_identity_lease,
                    expected,
                    &marker,
                    snapshot_check.as_ref(),
                    nested,
                );
                if let Err(error) = saved {
                    // Retain the ordinary final receipt only when publication
                    // was blocked before its transaction began.
                    if snapshot_check.is_some()
                        || skip_after
                        || final_unhooked_abort
                            && matches!(error, crate::task_scheduler::HookFenceError::WriteLockBusy)
                    {
                        retained = Some(crate::task_scheduler::AbortRun::KnownConversationCancel(
                            crate::task_scheduler::KnownConversationCancel::from_receipt(
                                receipt,
                                marker,
                                _identity_lease,
                                snapshot_check,
                                nested,
                                match error {
                                    crate::task_scheduler::HookFenceError::WriteLockBusy => {
                                        crate::task_scheduler::KnownCancelCommitState::Busy
                                    }
                                    crate::task_scheduler::HookFenceError::Conflict => {
                                        crate::task_scheduler::KnownCancelCommitState::Stale
                                    }
                                    _ => crate::task_scheduler::KnownCancelCommitState::Uncertain,
                                },
                                graph_start_boundary,
                            ),
                        ));
                        return Ok(Step::Succeed(serde_json::Value::Null));
                    }
                    let known = if nested {
                        admission.store_nested_conversation_cancel_receipt_and_retire(
                            self,
                            &receipt,
                            &_identity_lease,
                            expected,
                            &marker,
                        )
                    } else {
                        admission.store_conversation_cancel_receipt_and_retire(
                            self,
                            &receipt,
                            &_identity_lease,
                            expected,
                            &marker,
                        )
                    };
                    if known.is_err() {
                        if nested {
                            admission.retire_nested_conversation_cancel_unknown(
                                &receipt.claim,
                                &_identity_lease,
                                expected,
                                &marker,
                            )?;
                        } else {
                            admission.retire_conversation_cancel_unknown(
                                &receipt.claim,
                                &_identity_lease,
                                expected,
                                &marker,
                            )?;
                        }
                    }
                    return Err(format!(
                        "conversation cancel result requires reconciliation: {error}"
                    ));
                }
                #[cfg(test)]
                crate::task_scheduler::report_conversation_receipt_saved(task.id());
                return Ok(Step::Succeed(serde_json::Value::Null));
            }
            if !self.replay_safe
                && self.park_cancel.is_some()
                && task.checkpoint().phase != "replay-safe-async-wait"
            {
                return Err(
                    "unsafe execution is not a proven park; reconciliation required".into(),
                );
            }
            if !self.block_results
                || !self
                    .identity
                    .matches(self.tool.as_ref(), &self.implementation, self.version)
            {
                return Err("abort hook identity changed".into());
            }
            if let Some(value) = admission.abort_hook_receipt(self, None)? {
                super::validate_aborted_after_result(&value)?;
                return Ok(Step::Succeed(serde_json::Value::Null));
            }
            if let Some((cancel, retry)) = &self.park_cancel
                && task.checkpoint().phase == "replay-safe-async-wait"
            {
                // The host serializes every Tool and callback configuration change
                // through this nonblocking identity lease. It is held through the
                // bounded callback, not across any scheduler or store lock.
                let identity_tool: Arc<dyn Tool> = self.tool.clone();
                let _identity_lease = match &self.woken_identity {
                    Some(expected) => Some(
                        crate::nested_identity::checked_lease(&identity_tool, expected).map_err(
                            |_| "woken cancel identity unavailable; reconciliation required",
                        )?,
                    ),
                    None => None,
                };
                if self.woken_identity.is_some()
                    && !self.identity.matches(
                        self.tool.as_ref(),
                        &self.implementation,
                        self.version,
                    )
                {
                    return Err("woken cancel tool identity changed".into());
                }
                let stored: ParkCheckpoint = serde_json::from_value(task.checkpoint().data.clone())
                    .map_err(|_| "invalid parked cancel checkpoint")?;
                if stored.version != 2
                    || stored.park_attempt.is_none()
                    || !stored.arguments.is_object()
                    || !jsonschema::validator_for(&self.identity.spec.parameters)
                        .is_ok_and(|schema| schema.is_valid(&stored.arguments))
                {
                    return Err("unsupported parked cancel checkpoint".into());
                }
                let decision = admission.park_cancel_claim(self, false, *retry)?;
                if !self.replay_safe
                    && decision == crate::task_scheduler::ParkCancelDecision::Uncertain
                {
                    return Err("unsafe cancel outcome uncertain; reconciliation required".into());
                }
                if decision == crate::task_scheduler::ParkCancelDecision::Invoke {
                    #[cfg(test)]
                    if let Some(dir) = std::env::var_os("PI_TEST_PARK_CANCEL_SPEC_BARRIER") {
                        let dir = std::path::PathBuf::from(dir);
                        std::fs::write(dir.join("spec-barrier"), b"yes")
                            .map_err(|e| e.to_string())?;
                        while !dir.join("spec-release").exists() {
                            std::thread::sleep(std::time::Duration::from_millis(5));
                        }
                    }
                    #[cfg(test)]
                    if let Some(dir) = std::env::var_os("PI_TEST_PARK_CANCEL_AFTER_CLAIM") {
                        std::fs::write(
                            std::path::PathBuf::from(dir).join("cancel-claimed"),
                            b"yes",
                        )
                        .map_err(|e| e.to_string())?;
                        loop {
                            std::thread::park();
                        }
                    }
                    if !self.identity.matches(
                        self.tool.as_ref(),
                        &self.implementation,
                        self.version,
                    ) {
                        return Err("cancel tool identity changed before dispatch".into());
                    }
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .map_err(|e| e.to_string())?;
                    let cancellation = pi_rs_core::CancellationToken::new();
                    let result = runtime.block_on(async {
                        admission.verify_park_cancel_dispatch(self, *retry)?;
                        if !self.identity.matches(
                            self.tool.as_ref(),
                            &self.implementation,
                            self.version,
                        ) {
                            return Err("cancel tool identity changed before dispatch".to_string());
                        }
                        #[cfg(test)]
                        {
                            let hook = cancel_dispatch_hooks().lock().unwrap().remove(&task.id());
                            if let Some(hook) = hook {
                                hook();
                            }
                        }
                        Ok::<_, String>(
                            tokio::time::timeout(
                                std::time::Duration::from_secs(30),
                                cancel.cancel(
                                    stored.arguments,
                                    stored.checkpoint,
                                    ToolContext {
                                        operation_id: task.id(),
                                        cancellation: cancellation.clone(),
                                    },
                                ),
                            )
                            .await,
                        )
                    })?;
                    cancellation.cancel();
                    if matches!(result, Ok(Ok(()))) {
                        admission.park_cancel_claim(self, true, *retry)?;
                        #[cfg(test)]
                        if let Some(dir) = std::env::var_os("PI_TEST_PARK_CANCEL_AFTER_RETURN") {
                            std::fs::write(
                                std::path::PathBuf::from(dir).join("cancel-returned"),
                                b"yes",
                            )
                            .map_err(|e| e.to_string())?;
                            loop {
                                std::thread::park();
                            }
                        }
                    } else if !self.replay_safe {
                        return Err(
                            "unsafe cancel outcome uncertain; reconciliation required".into()
                        );
                    }
                }
            }
            let args = match task.checkpoint().phase.as_str() {
                "initial" | "replay-safe-async-hook-gate" => task.input().clone(),
                "replay-safe-async-prepared" | "replay-safe-async-after" => {
                    serde_json::from_value::<HookCheckpoint>(task.checkpoint().data.clone())
                        .map_err(|_| "invalid hook checkpoint")?
                        .arguments
                }
                "replay-safe-async-wait" => {
                    serde_json::from_value::<ParkCheckpoint>(task.checkpoint().data.clone())
                        .map_err(|_| "invalid park checkpoint")?
                        .arguments
                }
                _ => return Err("unsupported abort checkpoint".into()),
            };
            self.bounded_hook_arguments(&args)?;
            let gate = crate::runtime::ToolDiagnostic {
                severity: crate::runtime::DiagnosticSeverity::Error,
                code: Some("aborted".into()),
                message: "Tool was aborted".into(),
            };
            let initial = crate::extension::ToolBlockResult {
                output: vec![serde_json::json!({"type":"text","text":"Tool was aborted"})],
                diagnostics: vec![gate.clone()],
                extra: [("isError".into(), serde_json::json!(true))]
                    .into_iter()
                    .collect(),
            };
            let memo = AbortMemo(std::sync::atomic::AtomicBool::new(false));
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| e.to_string())?;
            let result = rt.block_on(async {
                let call = crate::extension::ToolCall {
                    name: self.identity.spec.name.clone(),
                    arguments: args,
                };
                let snapshot = serde_json::Value::Null;
                let ctx = crate::extension::Context {
                    snapshot: &snapshot,
                    memo: &memo,
                };
                let (value, reports) = self
                    .hook_registry()?
                    .after_tool_blocks(
                        &call,
                        initial,
                        matches!(task.owner(), crate::task::TaskOwner::Task(_)),
                        &ctx,
                    )
                    .await?;
                if !reports.is_empty() {
                    return Err("abort hook failed".to_string());
                }
                Ok(value)
            })?;
            if memo.0.load(std::sync::atomic::Ordering::Acquire) {
                return Err("abort hook used unavailable memo".into());
            }
            validate_content_hook_result(&result, Some(&gate), false)?;
            let value = serde_json::to_value(DurableTaskResult::Rich {
                task_content_v1: result,
            })
            .map_err(|e| e.to_string())?;
            super::validate_aborted_after_result(&value)?;
            #[cfg(test)]
            if let Some(dir) = std::env::var_os("PI_TEST_ABORT_STALE_LEASE") {
                if !admission.test_abort_stale_lease(self, &value) {
                    return Err("stale lease accepted".into());
                }
                std::fs::write(std::path::PathBuf::from(dir).join("stale-rejected"), b"yes")
                    .map_err(|e| e.to_string())?;
            }
            if !self
                .identity
                .matches(self.tool.as_ref(), &self.implementation, self.version)
            {
                return Err("abort hook identity changed during execution".into());
            }
            admission.abort_hook_receipt(self, Some(&value))?;
            #[cfg(test)]
            if let Some(dir) = std::env::var_os("PI_TEST_ABORT_AFTER_RECEIPT") {
                std::fs::write(
                    std::path::PathBuf::from(dir).join("abort-receipt"),
                    b"ready",
                )
                .unwrap();
                loop {
                    std::thread::park();
                }
            }
            Ok(Step::Succeed(serde_json::Value::Null))
        })();
        if let Some(known) = retained {
            Ok(known)
        } else {
            result.map(crate::task_scheduler::AbortRun::Step)
        }
    }
    fn run_with_admission_and_cancellation(
        &self,
        task: &Task,
        docs: &mut crate::document::TaskDocuments<'_>,
        admission: &AdmissionHandle<'_>,
        cancellation: &pi_rs_core::CancellationToken,
    ) -> Result<Step, String> {
        if !self
            .identity
            .matches(self.tool.as_ref(), &self.implementation, self.version)
        {
            return Err("tool identity changed".into());
        }
        if self.hook.is_some()
            && matches!(
                task.checkpoint().phase.as_str(),
                "initial" | "replay-safe-async-hook-gate" | "replay-safe-async-after"
            )
        {
            let result = if task.checkpoint().phase != "replay-safe-async-after" {
                self.before(task, docs, admission, cancellation)
            } else {
                self.after(task, docs, admission, cancellation)
            };
            if !self
                .identity
                .matches(self.tool.as_ref(), &self.implementation, self.version)
            {
                return Err("tool identity changed during hook".into());
            }
            return match result {
                Err(HookFenceError::WriteLockBusy) => Ok(Step::DeferUndispatched),
                Err(HookFenceError::Other(error))
                    if error == crate::task_scheduler::UNSAFE_ANCESTOR_BUSY =>
                {
                    Ok(Step::DeferUndispatched)
                }
                Ok(step) if !self.replay_safe => {
                    docs.stage_unsafe_hook_phase(&step)?;
                    Ok(step)
                }
                Err(error) => Err(error.to_string()),
                Ok(step) => Ok(step),
            };
        }
        let intent = match admission.checkpointable_durable_intent(
            false,
            self.replay_safe,
            Some(cancellation),
        ) {
            Ok(intent) => intent,
            Err(HookFenceError::WriteLockBusy) => return Ok(Step::DeferUndispatched),
            Err(HookFenceError::Other(error))
                if error == crate::task_scheduler::UNSAFE_ANCESTOR_BUSY =>
            {
                return Ok(Step::DeferUndispatched);
            }
            Err(error) => return Err(error.to_string()),
        };
        #[cfg(test)]
        crash_test_boundary(&self.tool.spec().name, task.id(), "intent");
        let carries_park_metadata = self.uses_nested_invalid_park_after(task, admission);
        let mut parked_metadata = ReportedMetadata::default();
        let (resume, saved_args) = match task.checkpoint().phase.as_str() {
            "initial" => (
                DurableToolResume {
                    checkpoint: None,
                    ended: vec![],
                },
                None,
            ),
            "replay-safe-async-prepared" if self.hook.is_some() => {
                let stored: HookCheckpoint = serde_json::from_value(task.checkpoint().data.clone())
                    .map_err(|_| "invalid hook checkpoint")?;
                if stored.version != 1
                    || stored.outcome.is_some()
                    || stored.host_error.is_some()
                    || stored.invalid_execution_park
                {
                    return Err("invalid prepared hook checkpoint".into());
                }
                (
                    DurableToolResume {
                        checkpoint: None,
                        ended: vec![],
                    },
                    Some(stored.arguments),
                )
            }
            "replay-safe-async-wait" if parked_task_woke(task) => {
                let stored: ParkCheckpoint = serde_json::from_value(task.checkpoint().data.clone())
                    .map_err(|_| "invalid durable checkpoint")?;
                if !matches!(stored.version, 1 | 2)
                    || (stored.version == 2 && stored.park_attempt.is_none())
                {
                    return Err("unsupported durable checkpoint version".into());
                }
                if carries_park_metadata {
                    if let Some(metadata) = stored.reported_metadata {
                        metadata.validate()?;
                        parked_metadata = metadata;
                    } else {
                        parked_metadata =
                            legacy_park_metadata(admission.owner_store(), task, &intent)?;
                    }
                }
                (
                    DurableToolResume {
                        checkpoint: Some(stored.checkpoint),
                        ended: task.ended_children().unwrap_or_default().to_vec(),
                    },
                    Some(stored.arguments),
                )
            }
            _ => return Err("invalid durable checkpoint or wake".into()),
        };
        let fresh_unhooked = if admission.is_conversation_checkpointable()
            && saved_args.is_none()
            && task.restarts() == 0
            && self.replay_safe
            && self.hook.is_none()
        {
            docs.prove_first_checkpointable_intent(&intent)?
        } else {
            false
        };
        let unsafe_first = admission.is_conversation_checkpointable()
            && saved_args.is_none()
            && task.restarts() == 0
            && !self.replay_safe
            && self.hook.is_none();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| e.to_string())?;
        let mut output_limits = self.tool.output_limits();
        output_limits.max_bytes = output_limits.max_bytes.min(4 * 1024);
        let host = Host {
            task: task.clone(),
            docs: TaskDocsMutex::new(docs),
            children: &self.children,
            started: Mutex::new(HashSet::new()),
            immediate: Mutex::new(HashSet::new()),
            cancellation,
            admission,
            progress: Mutex::new(ReportedProgress::default()),
            parked_metadata,
            output_limits,
        };
        let mut pending_state = None;
        let mut failed_arguments = None;
        let execution = runtime.block_on(async {
            let args = match saved_args {
                Some(args) => args,
                None => tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return Err("argument preparation cancelled".into()),
                    prepared = self.tool.prepare_arguments(task.input().clone()) => match prepared {
                        Ok(args) => args,
                        Err(_) if !cancellation.is_cancelled() && (fresh_unhooked || (unsafe_first && host.docs.lock().await?.prove_first_checkpointable_intent(&intent)?)) => return Ok((DurableToolStep::Complete(Outcome::Failed("argument preparation failed".into())), serde_json::Value::Null, unsafe_first)),
                        Err(error) => return Err(error.to_string()),
                    },
                },
            };
            if cancellation.is_cancelled() { return Err("tool execution cancelled".into()); }
            if task.child_wait_timed_out() {
                let start = admission.code_mode_start(cancellation, None)?;
                let cutoff = task.child_wait_deadline().ok_or("missing Code Mode wake deadline")?;
                if start.deadline_millis()?.is_some_and(|at| at <= cutoff) {
                    let timeout = start.timeout_millis.ok_or("missing Code Mode timeout")?;
                    let result = Outcome::Failed(format!("Script timed out: Execution timed out after {timeout} ms"));
                    return Ok((DurableToolStep::Complete(result), args, false));
                }
                let journal = admission.code_mode_journal(cancellation, None)?;
                // The invocation may already have committed its timeout delivery
                // before a crash, so validate against both pending and delivered calls.
                if !journal.has_child_deadline(cutoff) {
                    return Err("Code Mode wake does not match a recorded deadline".into());
                }
            }
            if !args.is_object()
                || serde_json::to_vec(&args).map_err(|e| e.to_string())?.len() > 16 * 1024 * 1024
                || !jsonschema::validator_for(&self.tool.spec().parameters)
                    .is_ok_and(|v| v.is_valid(&args))
            {
                if fresh_unhooked || (unsafe_first && host.docs.lock().await?.prove_first_checkpointable_intent(&intent)?) {
                    return Ok((DurableToolStep::Complete(Outcome::Failed("normalized arguments do not match schema".into())), serde_json::Value::Null, unsafe_first));
                }
                return Err("normalized arguments do not match schema".into());
            }
            admission.record_cancel_subject_arguments(cancellation, &args).await?;
            let context = ToolContext {
                operation_id: task.id(),
                cancellation: cancellation.clone(),
            };
            let result = if let Some(ordinary) = &self.stateful {
                let (address, state) = host.load_tool_state().await?;
                let result = ordinary
                    .run_ordinary(
                        args.clone(),
                        context,
                        &host,
                        super::OrdinaryInvocation::Transaction(state.as_ref()),
                    )
                    .await?;
                if let Some(calls) = result.park {
                    super::code_mode_park(calls)
                } else {
                    if let Some(replacement) = result.reply.state {
                        let serde_json::Value::Object(value) = encode_tool_state(&replacement)? else {
                            return Err("invalid tool state".into());
                        };
                        pending_state = Some((address, value));
                    }
                    DurableToolStep::Complete(result.reply.outcome)
                }
            } else {
                match self.tool.execute_durable(args.clone(), context, resume, &host).await {
                    Ok(result) => result,
                    Err(error) => {
                        if self.replay_safe
                            && matches!(task.owner(), crate::task::TaskOwner::Task(_))
                            && !cancellation.is_cancelled()
                            && self.identity.matches(self.tool.as_ref(), &self.implementation, self.version)
                        {
                            failed_arguments = Some(args);
                        }
                        return Err(error);
                    }
                }
            };
            Ok::<_, String>((result, args, false))
        });
        let (result, args, no_dispatch) = match execution {
            Ok(execution) => execution,
            Err(reason) => {
                if let Some(arguments) = failed_arguments {
                    let docs = host.docs.into_inner()?;
                    self.stage_nested_subject(task, docs, &arguments, admission, cancellation);
                    return Ok(Step::Fail(reason));
                }
                return Err(reason);
            }
        };
        let budget = if admission.is_conversation_checkpointable() && self.hook.is_none() {
            ResultBudget::for_code_mode(&self.identity.spec, &args, &result, |child| {
                admission.has_code_mode_start(child)
            })?
        } else {
            ResultBudget::default()
        };
        if !self.replay_safe && !no_dispatch {
            admission.capture_unsafe_durable_outcome(&intent, &result, &args, budget)?;
            #[cfg(test)]
            {
                let hook = park_hooks().lock().unwrap().remove(&task.id());
                if let Some(hook) = hook {
                    hook();
                }
            }
        }
        if !self
            .identity
            .matches(self.tool.as_ref(), &self.implementation, self.version)
        {
            return Err("tool identity changed during execution".into());
        }
        let oversized = !budget.allows(
            serde_json::to_vec(&result)
                .map_err(|e| e.to_string())?
                .len(),
        );
        let mut successful_diagnostics = if !oversized
            && admission.is_conversation_checkpointable()
            && matches!(
                &result,
                DurableToolStep::Complete(
                    Outcome::Succeeded(_)
                        | Outcome::SucceededWithDetails { .. }
                        | Outcome::Structured { .. }
                        | Outcome::StructuredWithDetails { .. }
                )
            ) {
            host.progress
                .lock()
                .map_err(|error| error.to_string())?
                .replacement
                .diagnostics
                .clone()
        } else {
            Vec::new()
        };
        let mut invalid_wait = false;
        let step: Result<Step, String> = (|| match &result {
            _ if oversized => Err("durable result too large".into()),
            DurableToolStep::Complete(Outcome::Pending { .. } | Outcome::Unknown(_)) => {
                Err("uncertain tool outcome requires reconciliation".into())
            }
            DurableToolStep::Complete(outcome) if self.hook.is_some() => {
                let data = serde_json::to_value(HookCheckpoint {
                    version: 1,
                    arguments: args.clone(),
                    outcome: Some(outcome.clone()),
                    host_error: None,
                    invalid_execution_park: false,
                    diagnostics: if self.block_results {
                        std::mem::take(&mut successful_diagnostics)
                    } else {
                        Vec::new()
                    },
                    invalid_park_progress: None,
                })
                .map_err(|e| e.to_string())?;
                if serde_json::to_vec(&data).map_err(|e| e.to_string())?.len() > 65536 {
                    return Err("after checkpoint too large".into());
                }
                Ok(Step::Continue(Checkpoint {
                    phase: "replay-safe-async-after".into(),
                    data,
                }))
            }
            DurableToolStep::Complete(outcome) => Ok(Step::Succeed(
                serde_json::to_value(outcome).map_err(|e| e.to_string())?,
            )),
            DurableToolStep::Park { checkpoint, wait } => {
                let condition = match wait {
                    DurableWait::All(calls) | DurableWait::Any(calls) => {
                        let children = host.validate_wait(calls).map_err(|error| {
                            invalid_wait = matches!(error, WaitValidationError::Invalid(_));
                            String::from(error)
                        })?;
                        if matches!(wait, DurableWait::All(_)) {
                            WaitFor::Tasks(children)
                        } else {
                            WaitFor::TasksAny(children)
                        }
                    }
                    DurableWait::CodeMode(calls) => host.code_mode_wait(calls, None)?,
                    DurableWait::CodeModeRegistry {
                        calls,
                        observed,
                        until_millis,
                    } => host.code_mode_wait(calls, Some((*observed, *until_millis)))?,
                    DurableWait::CodeModeWork {
                        calls,
                        submission_until_millis,
                        registry,
                    } => host.code_mode_work_wait(calls, *submission_until_millis, *registry)?,
                    DurableWait::RegistryChange {
                        observed,
                        until_millis,
                    } => {
                        if !self.replay_safe {
                            return Err("registry waits require a replay-safe tool".into());
                        }
                        validate_registry_wait(*observed, *until_millis).map_err(|_| {
                            invalid_wait = true;
                            "invalid registry wait"
                        })?;
                        WaitFor::RegistryChange {
                            observed: *observed,
                            until_millis: *until_millis,
                        }
                    }
                    #[cfg(test)]
                    DurableWait::Signal(_) => return Err("signal waits are unsupported".into()),
                };
                #[cfg(test)]
                let legacy_fixture = std::env::var_os("PI_TEST_LEGACY_PARK_CANCEL").is_some();
                #[cfg(not(test))]
                let legacy_fixture = false;
                let proven_park = (self.park_cancel.is_some()
                    || self._conversation_cancel.is_some())
                    && !legacy_fixture;
                let mut park = ParkCheckpoint {
                    version: if proven_park { 2 } else { 1 },
                    arguments: args.clone(),
                    checkpoint: checkpoint.clone(),
                    park_attempt: if proven_park {
                        Some(task.attempt_id().ok_or("missing park attempt")?)
                    } else {
                        None
                    },
                    reported_metadata: None,
                };
                if serde_json::to_vec(&park).map_err(|e| e.to_string())?.len() > 65536 {
                    return Err("durable checkpoint too large".into());
                }
                // Adding restart provenance must not reduce the existing checkpoint budget.
                if self.restart_after
                    && !legacy_fixture
                    && matches!(task.owner(), crate::task::TaskOwner::Task(_))
                {
                    park.version = 2;
                    park.park_attempt = Some(task.attempt_id().ok_or("missing park attempt")?);
                }
                if carries_park_metadata {
                    // Persist the bounded metadata with the park, even on a silent wake.
                    // Its budget is independent of the arguments and tool checkpoint.
                    let progress = host.progress.lock().map_err(|error| error.to_string())?;
                    let reported = ReportedMetadata::from_report(&progress.replacement);
                    park.reported_metadata = Some(host.parked_metadata.merge(reported)?);
                }
                let data = serde_json::to_value(park).map_err(|e| e.to_string())?;
                Ok(Step::Wait {
                    checkpoint: Checkpoint {
                        phase: "replay-safe-async-wait".into(),
                        data,
                    },
                    condition,
                    children: vec![],
                })
            }
        })();
        let step = match step {
            Err(reason)
                if matches!(result, DurableToolStep::Park { .. })
                    && matches!(task.owner(), crate::task::TaskOwner::Task(_))
                    && !cancellation.is_cancelled() =>
            {
                let docs = host.docs.into_inner()?;
                if invalid_wait && carries_park_metadata {
                    // A rejected park cannot commit the effects staged for that park.
                    docs.discard_staged();
                    let progress = host
                        .progress
                        .into_inner()
                        .map_err(|error| error.to_string())?
                        .replacement;
                    let step = self.host_result_checkpoint_for_phase(
                        args,
                        "invalid_park",
                        &reason,
                        Some(
                            host.parked_metadata
                                .merge(ReportedMetadata::from_report(&progress))?,
                        ),
                    )?;
                    let Step::Continue(checkpoint) = &step else {
                        return Err("invalid after checkpoint step".into());
                    };
                    docs.stage_checkpointable_durable_result(intent, checkpoint)?;
                    return Ok(step);
                }
                // The tool reached intent. Retain its subject with the failure.
                self.stage_nested_subject(task, docs, &args, admission, cancellation);
                return Ok(Step::Fail(reason));
            }
            step => step?,
        };
        let docs = host.docs.into_inner()?;
        if matches!(step, Step::Succeed(_)) && args.is_object() {
            self.stage_nested_subject(task, docs, &args, admission, cancellation);
        }
        if self.hook.is_none() {
            docs.stage_checkpointable_result_diagnostics(successful_diagnostics)?;
        }
        if no_dispatch {
            let DurableToolStep::Complete(outcome) = &result else {
                return Err("invalid no-dispatch result".into());
            };
            docs.stage_unsafe_no_dispatch(&intent, outcome)?;
        }
        docs.stage_checkpointable_durable_result(intent, &result)?;
        if !self.replay_safe
            && let Step::Wait {
                checkpoint,
                condition,
                ..
            } = &step
        {
            docs.stage_unsafe_park_proof(checkpoint, condition)?;
        }
        if let Some((address, value)) = pending_state {
            docs.put(&address, value)
                .map_err(|_| "cannot stage tool state")?;
        }
        #[cfg(test)]
        crash_test_boundary(&self.tool.spec().name, task.id(), "result");
        Ok(step)
    }
}

#[cfg(test)]
mod evidence_tests {
    use super::*;

    #[test]
    fn combined_progress_keeps_latest_details_and_clips_to_the_existing_byte_limit() {
        use crate::runtime::{DiagnosticSeverity, ToolDiagnostic};

        let diagnostic = |code: &str| ToolDiagnostic {
            severity: DiagnosticSeverity::Warn,
            code: Some(code.into()),
            message: "x".repeat(4096),
        };
        let parked = DurableToolProgress {
            diagnostics: vec![diagnostic("oldest"), diagnostic("recent_park")],
            ..Default::default()
        };
        let woken = DurableToolProgress {
            details: Some(serde_json::json!("y".repeat(23 * 1024))),
            diagnostics: vec![diagnostic("wake")],
            ..Default::default()
        };
        for report in [&parked, &woken] {
            let encoded = serde_json::to_vec(report).unwrap();
            validate_durable_progress(report, encoded.len()).unwrap();
        }

        let retained = ReportedMetadata::from_report(&parked)
            .merge(ReportedMetadata::from_report(&woken))
            .unwrap();
        retained.validate().unwrap();
        assert_eq!(retained.details, woken.details);
        assert!(retained.diagnostics_truncated);
        assert_eq!(
            retained.diagnostics,
            vec![diagnostic("recent_park"), diagnostic("wake")]
        );
    }

    #[test]
    fn legacy_silent_repark_recovers_only_progress_linked_by_retained_intents_and_results() {
        exercise_legacy_silent_repark(true);
    }

    #[test]
    fn unlinked_v1_silent_repark_recovers_progress_from_the_original_park_commit() {
        exercise_legacy_silent_repark(false);
    }

    fn exercise_legacy_silent_repark(linked: bool) {
        use crate::async_task_tool::durable_progress_key;
        use crate::runtime::{DiagnosticSeverity, ToolDiagnostic};
        use crate::task::{RegistryWake, TaskOwner};
        use crate::task_store::{TaskStore, key};
        use durable_store::{Mutation, Store};
        use serde_json::json;
        use uuid::Uuid;

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("tasks");
        let store = Store::open(&path).unwrap();
        let id = Uuid::new_v4();
        let observed = Uuid::new_v4();
        let arguments = json!({"path": "fixture/file"});
        let mut task = Task::new(
            id,
            TaskOwner::Task(Uuid::new_v4()),
            Checkpoint {
                phase: "replay-safe-async-prepared".into(),
                data: json!({"version": 1, "arguments": arguments}),
            },
            3,
        )
        .unwrap()
        .registered("fixture".into(), true)
        .into_task_tool();
        let put = |key, value| Mutation::Put { key, value };
        let report = DurableToolProgress {
            details: Some(json!({"stage": "before first park"})),
            diagnostics: vec![ToolDiagnostic {
                severity: DiagnosticSeverity::Warn,
                code: Some("earlier".into()),
                message: "reported before the first park".into(),
            }],
            ..Default::default()
        };
        let persisted = |task: &Task, old_schema: bool| {
            let mut value = serde_json::to_value(task).unwrap();
            if old_schema {
                // The old reservation cleared retired_attempt_id without
                // copying it to a waking_park_attempt field.
                value.as_object_mut().unwrap().remove("waking_park_attempt");
            }
            serde_json::to_vec(&value).unwrap()
        };
        let park_without_result = if linked {
            "silent repark"
        } else {
            "first park"
        };
        let mut missing_result_key = Vec::new();
        for checkpoint in ["first park", "silent repark"] {
            let attempt = Uuid::new_v4();
            task.start_attempt(attempt).unwrap();
            let running = task.clone();
            store
                .commit(&[], &[put(key(id), persisted(&running, !linked))])
                .unwrap();
            let mut intent_key =
                format!("durable/replay-safe-async/{id}/{attempt}/intent").into_bytes();
            store
                .commit(
                    &[],
                    &[put(intent_key.clone(), persisted(&running, !linked))],
                )
                .unwrap();
            if checkpoint == "first park" {
                store
                    .commit(
                        &[],
                        &[put(
                            durable_progress_key(id, attempt),
                            serde_json::to_vec(&report).unwrap(),
                        )],
                    )
                    .unwrap();
            } else {
                // The latest row for this task can belong to an interrupted
                // attempt. It is not the silent park's report.
                let unrelated = DurableToolProgress {
                    details: Some(json!("unrelated execution")),
                    ..Default::default()
                };
                store
                    .commit(
                        &[],
                        &[put(
                            durable_progress_key(id, Uuid::new_v4()),
                            serde_json::to_vec(&unrelated).unwrap(),
                        )],
                    )
                    .unwrap();
            }

            let legacy = if checkpoint == "first park" || !linked {
                json!({"version": 1, "arguments": arguments, "checkpoint": checkpoint})
            } else {
                json!({
                    "version": 2,
                    "arguments": arguments,
                    "checkpoint": checkpoint,
                    "park_attempt": attempt,
                })
            };
            task.advance(Checkpoint {
                phase: "replay-safe-async-wait".into(),
                data: legacy,
            })
            .unwrap();
            task.wait(WaitFor::RegistryChange {
                observed,
                until_millis: 100,
            })
            .unwrap();
            task.record_completed_attempt(&running).unwrap();
            let result = DurableToolStep::Park {
                checkpoint: json!(checkpoint),
                wait: DurableWait::RegistryChange {
                    observed,
                    until_millis: 100,
                },
            };
            intent_key.extend_from_slice(b"/result");
            store
                .commit(
                    &[],
                    &[
                        put(key(id), persisted(&task, !linked)),
                        put(intent_key.clone(), serde_json::to_vec(&result).unwrap()),
                    ],
                )
                .unwrap();
            if checkpoint == park_without_result {
                missing_result_key = intent_key;
            }
            if checkpoint == "first park" {
                task.wake().unwrap();
                task.set_registry_wake(RegistryWake::Published);
                store
                    .commit(&[], &[put(key(id), persisted(&task, !linked))])
                    .unwrap();
            }
        }
        drop(store);

        let store = Store::open(&path).unwrap();
        let mut task = TaskStore::new(&store).load(id).unwrap().unwrap().task;
        task.wake().unwrap();
        task.set_registry_wake(RegistryWake::Published);
        store
            .commit(&[], &[put(key(id), persisted(&task, false))])
            .unwrap();
        let attempt = Uuid::new_v4();
        task.start_attempt(attempt).unwrap();
        store
            .commit(&[], &[put(key(id), persisted(&task, false))])
            .unwrap();
        let wake_key = format!("durable/replay-safe-async/{id}/{attempt}/intent").into_bytes();
        store
            .commit(&[], &[put(wake_key.clone(), persisted(&task, false))])
            .unwrap();

        let recovered = legacy_park_metadata(&store, &task, &wake_key).unwrap();
        assert_eq!(recovered.details, report.details);
        assert_eq!(recovered.diagnostics, report.diagnostics);
        assert!(!recovered.diagnostics_truncated);

        // The earlier report still exists, but part of its park evidence
        // is missing. The unrelated report must remain excluded.
        store
            .commit(
                &[],
                &[Mutation::Delete {
                    key: missing_result_key,
                }],
            )
            .unwrap();
        assert!(
            legacy_park_metadata(&store, &task, &wake_key)
                .unwrap()
                .is_empty()
        );
    }
    #[test]
    fn park_cancel_rejects_persisted_registry_wake_after_abort() {
        use crate::task::{RegistryWake, TaskOwner};
        use durable_store::Mutation;
        use serde_json::json;
        use uuid::Uuid;

        let dir = tempfile::tempdir().unwrap();
        let store = durable_store::Store::open(dir.path().join("tasks")).unwrap();
        let argument = json!({});
        let id = Uuid::new_v4();
        let park_attempt = Uuid::new_v4();
        let mut intent = Task::new(
            id,
            TaskOwner::Conversation(Uuid::new_v4()),
            Checkpoint {
                phase: "replay-safe-async-prepared".into(),
                data: json!({"arguments":argument}),
            },
            3,
        )
        .unwrap()
        .registered("registry-wait-tool".into(), true);
        intent.start_attempt(park_attempt).unwrap();
        let checkpoint = json!({"original_deadline":100});
        let observed = Uuid::new_v4();
        let result = DurableToolStep::Park {
            checkpoint: checkpoint.clone(),
            wait: DurableWait::RegistryChange {
                observed,
                until_millis: 100,
            },
        };
        let mut waiting = intent.clone();
        waiting
            .advance(Checkpoint {
                phase: "replay-safe-async-wait".into(),
                data: serde_json::to_value(ParkCheckpoint {
                    version: 2,
                    arguments: argument,
                    checkpoint,
                    park_attempt: Some(park_attempt),
                    reported_metadata: None,
                })
                .unwrap(),
            })
            .unwrap();
        waiting
            .wait(WaitFor::RegistryChange {
                observed,
                until_millis: 100,
            })
            .unwrap();

        let intent_prefix = format!("durable/replay-safe-async/{id}");
        store
            .commit(
                &[],
                &[
                    Mutation::Put {
                        key: format!("{intent_prefix}/{park_attempt}/intent").into_bytes(),
                        value: serde_json::to_vec(&intent).unwrap(),
                    },
                    Mutation::Put {
                        key: format!("{intent_prefix}/{park_attempt}/intent/result").into_bytes(),
                        value: serde_json::to_vec(&result).unwrap(),
                    },
                ],
            )
            .unwrap();
        let mut aborted_while_parked = waiting.clone();
        aborted_while_parked.request_abort().unwrap();
        assert!(
            park_cancel_provenance_checks(
                &store,
                &aborted_while_parked,
                store.put_version().unwrap()
            )
            .is_ok()
        );

        waiting.wake().unwrap();
        waiting.set_registry_wake(RegistryWake::Published);
        let resumed_attempt = Uuid::new_v4();
        waiting.start_attempt(resumed_attempt).unwrap();
        store
            .commit(
                &[],
                &[Mutation::Put {
                    key: format!("{intent_prefix}/{resumed_attempt}/intent").into_bytes(),
                    value: serde_json::to_vec(&waiting).unwrap(),
                }],
            )
            .unwrap();
        waiting.request_abort().unwrap();
        assert_eq!(
            waiting.registry_wake(),
            None,
            "abort clears transient wake fields"
        );
        assert_eq!(
            park_cancel_provenance_checks(&store, &waiting, store.put_version().unwrap())
                .unwrap_err(),
            "park epoch has a woken execution intent",
        );
    }

    #[test]
    fn rejects_ambiguous_or_malformed_after_evidence() {
        let checkpoint = |outcome: Outcome, host_error: Option<&str>| {
            serde_json::to_value(HookCheckpoint {
                version: 1,
                arguments: serde_json::json!({}),
                outcome: Some(outcome),
                host_error: host_error.map(str::to_owned),
                invalid_execution_park: false,
                diagnostics: Vec::new(),
                invalid_park_progress: None,
            })
            .unwrap()
        };
        assert!(
            after_checkpoint_evidence(&checkpoint(Outcome::Unknown("uncertain".into()), None))
                .is_err()
        );
        assert!(
            after_checkpoint_evidence(&checkpoint(
                Outcome::Succeeded("done".into()),
                Some("blocked")
            ))
            .is_err()
        );
        assert!(
            after_checkpoint_evidence(&checkpoint(Outcome::Failed("bad".into()), Some("unknown")))
                .is_err()
        );
        assert!(
            after_checkpoint_evidence(
                &serde_json::json!({"version":1,"arguments":{},"outcome":null})
            )
            .is_err()
        );
    }
}

#[cfg(all(test, unix))]
mod conversation_receipt_kill_tests {
    use super::*;
    use futures_util::{StreamExt, stream};
    use pi_rs_core::{
        Error, Message, Model, ModelEvent, ModelRequest, ModelStream, ToolCall, ToolSpec,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    struct ModelStub;
    #[async_trait::async_trait]
    impl Model for ModelStub {
        async fn stream(&self, request: ModelRequest) -> Result<ModelStream, Error> {
            let done = request
                .messages
                .iter()
                .any(|message| matches!(message, Message::Tool { .. }));
            Ok(stream::iter(vec![Ok(ModelEvent::Complete {
                calls: if done {
                    vec![]
                } else {
                    vec![ToolCall {
                        id: "call".into(),
                        name: "root".into(),
                        arguments: "{}".into(),
                    }]
                },
                usage: None,
            })])
            .boxed())
        }
    }
    struct Root(Arc<AtomicUsize>);
    #[async_trait::async_trait]
    impl Tool for Root {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "root".into(),
                description: "".into(),
                parameters: serde_json::json!({"type":"object"}),
            }
        }
        async fn invoke(&self, _: serde_json::Value, _: ToolContext) -> Outcome {
            unreachable!()
        }
    }
    #[async_trait::async_trait]
    impl DurableAsyncTool for Root {
        async fn execute_durable(
            &self,
            _: serde_json::Value,
            _: ToolContext,
            _: DurableToolResume,
            _: &dyn DurableTaskHost,
        ) -> Result<DurableToolStep, String> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(DurableToolStep::Complete(Outcome::Succeeded(
                "external-result".into(),
            )))
        }
    }
    fn setup(
        calls: Arc<AtomicUsize>,
    ) -> (crate::runtime::Options, crate::task_scheduler::Registry) {
        let mut registry = crate::task_scheduler::Registry::default();
        let adapter = crate::async_task_tool::register_conversation_unsafe_durable_tool(&mut registry, Arc::new(Root(calls)), "receipt-boundary", 1, vec![], crate::async_task_tool::UnsafeDurableAuthorization::interruption_requires_reconciliation()).unwrap();
        (
            crate::runtime::Options {
                model: Arc::new(ModelStub),
                tools: vec![adapter.register()],
                restart_limit: 4,
                max_turns: 4,
                uncertain_policy: crate::recovery::UncertainPolicy::RequireReconciliation,
            },
            registry,
        )
    }
    #[tokio::test]
    async fn worker() {
        let Some(dir) = std::env::var_os("PI_TEST_UNSAFE_CONV_RECEIPT_DIR") else {
            return;
        };
        let dir = std::path::PathBuf::from(dir);
        let (options, registry) = setup(Arc::new(AtomicUsize::new(0)));
        let mut scheduler = crate::runtime::Scheduler::open(dir.join("db"), options).unwrap();
        let _driver = scheduler.start_tasks(registry).unwrap();
        let id = scheduler
            .create_conversation(crate::runtime::Config {
                model: "test".into(),
                system_prompt: "".into(),
                max_output_tokens: 100,
            })
            .unwrap();
        std::fs::write(dir.join("conversation"), id.to_string()).unwrap();
        scheduler.submit(id, None, "work".into()).unwrap();
        std::future::pending::<()>().await;
    }
    #[tokio::test]
    async fn kill_after_unsafe_receipt_preserves_evidence_without_replay() {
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
                .args([
                    "--exact",
                    "async_task_tool::replay_safe::conversation_receipt_kill_tests::worker",
                ])
                .env("PI_TEST_UNSAFE_CONV_RECEIPT_DIR", dir.path())
                .env("PI_TEST_REPLAY_SAFE_DIR", dir.path())
                .env("PI_TEST_REPLAY_SAFE_CUT", "result")
                .spawn()
                .unwrap(),
        );
        tokio::time::timeout(Duration::from_secs(15), async {
            while !dir.path().join("cut").exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        child.0.kill().unwrap();
        child.0.wait().unwrap();
        let task_id: uuid::Uuid = std::fs::read_to_string(dir.path().join("cut"))
            .unwrap()
            .parse()
            .unwrap();
        let id: uuid::Uuid = std::fs::read_to_string(dir.path().join("conversation"))
            .unwrap()
            .parse()
            .unwrap();
        let store = durable_store::Store::open(&path).unwrap();
        let receipts =
            crate::async_task_tool::read_unsafe_durable_receipts(&store, task_id).unwrap();
        assert_eq!(receipts.len(), 1);
        assert_eq!(
            receipts[0].outcome,
            Outcome::Succeeded("external-result".into())
        );
        let task = crate::task_store::TaskStore::new(&store)
            .load(task_id)
            .unwrap()
            .unwrap()
            .task;
        assert!(matches!(task.state(), crate::task::TaskState::Running));
        drop(store);
        let calls = Arc::new(AtomicUsize::new(0));
        let (options, registry) = setup(calls.clone());
        let mut scheduler = crate::runtime::Scheduler::open(&path, options).unwrap();
        let driver = scheduler.start_tasks(registry).unwrap();
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let store = durable_store::Store::open(&path).unwrap();
                let task = crate::task_store::TaskStore::new(&store)
                    .load(task_id)
                    .unwrap()
                    .unwrap()
                    .task;
                if task.is_terminal() {
                    assert!(matches!(task.state(), crate::task::TaskState::Failed(_)));
                    assert_eq!(
                        crate::async_task_tool::read_unsafe_durable_receipts(&store, task_id)
                            .unwrap(),
                        receipts
                    );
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
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(
            !scheduler
                .conversation(id)
                .unwrap()
                .messages
                .iter()
                .any(|message| matches!(message, Message::Tool { .. }))
        );
        let _ = driver.shutdown_with_pending();
        let _ = scheduler.shutdown().await;
    }
}
