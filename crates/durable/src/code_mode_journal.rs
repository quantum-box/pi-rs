//! Persist what the Code Mode VM observed before releasing the next result.
use crate::{async_task_tool::AsyncTaskCall, document::TaskDocument};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashSet},
    num::NonZeroU32,
};

pub(crate) const KEY: &str = "delivery";
const MAX_DOCUMENT_BYTES: usize = 1024 * 1024;
pub(crate) const START_KEY: &str = "start";

#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct StartDocument {
    pub start: Option<pi_rs_core::CodeModeStart>,
}

pub(crate) fn start_definition() -> TaskDocument<StartDocument> {
    TaskDocument {
        kind: "codemode.run".into(),
        version: NonZeroU32::MIN,
        initial: StartDocument::default(),
    }
}

pub(crate) fn validate_start(start: &pi_rs_core::CodeModeStart) -> Result<(), String> {
    let mut tools = HashSet::new();
    if start.fingerprint.is_empty()
        || !(0..=8_640_000_000_000_000).contains(&start.started_at_millis)
        || !start.store.is_object()
        || start
            .tools
            .iter()
            .any(|tool| tool.name.is_empty() || !tools.insert(&tool.name))
    {
        return Err("invalid Code Mode startup snapshot".into());
    }
    let mut namespaces = HashSet::new();
    for namespace in &start.namespaces {
        let prefix = format!("{}__", namespace.name);
        let mut members = HashSet::new();
        if namespace.name.is_empty()
            || !namespaces.insert(&namespace.name)
            || namespace.tools.iter().any(|tool| {
                tool.name.strip_prefix(&prefix).is_none_or(str::is_empty)
                    || !members.insert(&tool.name)
            })
        {
            return Err("invalid Code Mode namespace snapshot".into());
        }
    }
    start.deadline_millis()?;
    if serde_json::to_vec(start)
        .map_err(|error| error.to_string())?
        .len()
        > durable_store::MAX_SCOPED_DOCUMENT_FRAME_BYTES
    {
        return Err("Code Mode startup exceeds 8 MiB".into());
    }
    Ok(())
}

pub(crate) fn definition() -> TaskDocument<CodeModeJournal> {
    TaskDocument {
        kind: "codemode.journal".into(),
        version: NonZeroU32::MIN,
        initial: CodeModeJournal::default(),
    }
}

/// Journal state restored by the VM adapter before launching or replaying calls.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CodeModeJournal {
    revision: u64,
    first_issued: Option<u32>,
    entries: Vec<CodeModeJournalEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    call_fingerprints: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    namespace_deadlines: BTreeMap<u32, i64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    foreground_deadlines: BTreeMap<u32, i64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    child_deadlines: BTreeMap<u32, i64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CodeModeJournalEntry {
    pub delivery: CodeModeDelivery,
    /// The number of calls the VM confirmed after processing this delivery.
    pub issued_after: Option<u32>,
}

/// The result to replay in this journal position. The original timestamp
/// remains part of the replay even if the wall clock later moves backwards.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CodeModeDelivery {
    pub call_id: u32,
    pub at_millis: i64,
    pub result: CodeModeDeliveryResult,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum CodeModeDeliveryResult {
    /// Keep the owned child handle and reread its authenticated outcome.
    Tool(AsyncTaskCall),
    /// Keep the owned submission receipt reference for deterministic replay.
    Foreground(crate::owned_subagent::CodeModeForegroundCall),
    /// Its original call deadline passed before the parent observed an answer.
    ForegroundTimedOut,
    /// A foreground call failed before an owned submission was admitted.
    ForegroundRejected(String),
    /// No task was admitted for an unavailable namespace member. The script
    /// still observes a recorded result at this delivery position.
    NamespaceUnavailable(String),
    /// Admission failed before a child result was available.
    ChildRejected(String),
    /// The child did not settle by the configured nested-call deadline.
    ChildTimedOut,
    /// Globals lack child tasks, so retain their exact call and result.
    Global {
        name: String,
        arguments: Vec<Value>,
        outcome: Value,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CodeModeAcknowledgement {
    /// Number of deliveries already processed, zero for the initial run.
    pub sequence: usize,
    pub issued: u32,
}

/// An atomic update against a previously loaded journal revision.
#[derive(Debug, Default)]
pub struct CodeModeJournalBatch {
    pub expected_revision: u64,
    pub acknowledgements: Vec<CodeModeAcknowledgement>,
    pub deliveries: Vec<CodeModeDelivery>,
    /// Identities of newly acknowledged calls, starting after the saved prefix.
    pub call_fingerprints: Vec<String>,
    pub namespace_deadlines: Vec<(u32, i64)>,
    pub foreground_deadlines: Vec<(u32, i64)>,
    /// Absolute deadlines established before first attempting child admission.
    pub child_deadlines: Vec<(u32, i64)>,
}

impl CodeModeJournal {
    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn first_issued(&self) -> Option<u32> {
        self.first_issued
    }

    pub fn entries(&self) -> &[CodeModeJournalEntry] {
        &self.entries
    }

    /// Calls may only be launched after the VM acknowledged issuing them.
    pub fn authorized_through(&self) -> u32 {
        self.entries
            .iter()
            .filter_map(|entry| entry.issued_after)
            .max()
            .unwrap_or_else(|| self.first_issued.unwrap_or_default())
    }

    pub(crate) fn call_fingerprints(&self) -> &[String] {
        &self.call_fingerprints
    }

    pub(crate) fn namespace_deadline(&self, id: u32) -> Option<i64> {
        self.namespace_deadlines.get(&id).copied()
    }

    pub(crate) fn foreground_deadline(&self, id: u32) -> Option<i64> {
        self.foreground_deadlines.get(&id).copied()
    }

    pub(crate) fn foreground_deadlines_reached(
        &self,
        cutoff: i64,
    ) -> impl Iterator<Item = u32> + '_ {
        self.foreground_deadlines
            .iter()
            .filter_map(move |(&id, &at)| (at <= cutoff).then_some(id))
    }

    pub(crate) fn child_deadline(&self, id: u32) -> Option<i64> {
        self.child_deadlines.get(&id).copied()
    }

    pub(crate) fn child_deadlines_reached(&self, cutoff: i64) -> impl Iterator<Item = u32> + '_ {
        self.child_deadlines
            .iter()
            .filter_map(move |(&id, &at)| (at <= cutoff).then_some(id))
    }

    pub(crate) fn has_child_deadline(&self, at: i64) -> bool {
        self.child_deadlines
            .values()
            .any(|&deadline| deadline == at)
    }

    pub(crate) fn pending_child_deadline(&self) -> Option<i64> {
        let delivered: HashSet<_> = self
            .entries
            .iter()
            .map(|entry| entry.delivery.call_id)
            .collect();
        self.child_deadlines
            .iter()
            .filter(|(id, _)| !delivered.contains(id))
            .map(|(_, deadline)| *deadline)
            .min()
    }

    pub(crate) fn updated(&self, batch: &CodeModeJournalBatch) -> Result<Self, String> {
        if batch.expected_revision != self.revision {
            return Err("Code Mode journal revision changed".into());
        }
        let mut next = self.clone();
        for &CodeModeAcknowledgement { sequence, issued } in &batch.acknowledgements {
            let count = if sequence == 0 {
                &mut next.first_issued
            } else {
                &mut next
                    .entries
                    .get_mut(sequence - 1)
                    .ok_or("Code Mode acknowledged an undelivered result")?
                    .issued_after
            };
            match count {
                Some(previous) if *previous != issued => {
                    return Err("Code Mode replay diverged in issued call count".into());
                }
                _ => *count = Some(issued),
            }
        }

        let mut issued = next.first_issued.unwrap_or_default();
        let mut observed_call = 0;
        for entry in &next.entries {
            observed_call = observed_call.max(entry.delivery.call_id);
            if let Some(count) = entry.issued_after {
                if count < issued || count < observed_call {
                    return Err("Code Mode issued call count regressed".into());
                }
                issued = count;
            }
        }

        next.call_fingerprints
            .extend_from_slice(&batch.call_fingerprints);
        if !next.call_fingerprints.is_empty()
            && (next.call_fingerprints.len() != issued as usize
                || (self.call_fingerprints.is_empty() && self.authorized_through() != 0))
        {
            return Err("Code Mode acknowledged calls without matching identities".into());
        }

        for (saved, deadlines) in [
            (&mut next.namespace_deadlines, &batch.namespace_deadlines),
            (&mut next.foreground_deadlines, &batch.foreground_deadlines),
        ] {
            for &(id, deadline) in deadlines {
                if id == 0
                    || id > issued
                    || deadline < 0
                    || saved.get(&id).is_some_and(|old| *old != deadline)
                {
                    return Err("invalid or changed Code Mode call deadline".into());
                }
                saved.insert(id, deadline);
            }
        }
        for &(id, at) in &batch.child_deadlines {
            if id == 0 || id > issued || at < 0 || next.child_deadlines.insert(id, at).is_some() {
                return Err("invalid or duplicate Code Mode child deadline".into());
            }
        }

        let mut seen = HashSet::new();
        let mut children = HashSet::new();
        for delivery in next
            .entries
            .iter()
            .map(|entry| &entry.delivery)
            .chain(&batch.deliveries)
        {
            if delivery.call_id == 0
                || delivery.call_id > issued
                || delivery.at_millis < 0
                || !seen.insert(delivery.call_id)
            {
                return Err("invalid or duplicate Code Mode delivery".into());
            }
            match &delivery.result {
                CodeModeDeliveryResult::ForegroundTimedOut
                    if next
                        .foreground_deadline(delivery.call_id)
                        .is_none_or(|at| delivery.at_millis < at) =>
                {
                    return Err("Code Mode foreground delivery precedes its deadline".into());
                }
                CodeModeDeliveryResult::Tool(call) if !children.insert(call.task_id()) => {
                    return Err("Code Mode delivery reused a child".into());
                }
                CodeModeDeliveryResult::ChildTimedOut
                    if next
                        .child_deadline(delivery.call_id)
                        .is_none_or(|at| delivery.at_millis < at) =>
                {
                    return Err("Code Mode child timeout requires a reached deadline".into());
                }
                CodeModeDeliveryResult::Global { name, .. } if name.trim().is_empty() => {
                    return Err("Code Mode global has no name".into());
                }
                _ => {}
            }
        }
        next.entries
            .extend(
                batch
                    .deliveries
                    .iter()
                    .cloned()
                    .map(|delivery| CodeModeJournalEntry {
                        delivery,
                        issued_after: None,
                    }),
            );
        if next != *self {
            next.revision = self
                .revision
                .checked_add(1)
                .ok_or("Code Mode journal revision exhausted")?;
            if serde_json::to_vec(&next)
                .map_err(|error| error.to_string())?
                .len()
                > MAX_DOCUMENT_BYTES
            {
                return Err("Code Mode journal exceeds 1 MiB".into());
            }
        }
        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        async_task_tool::{
            AsyncTaskResult, DurableAsyncTool, DurableTaskHost, DurableToolResume, DurableToolStep,
            DurableWait, ReplaySafeAuthorization, StandaloneNoHooksHost, UnhookedAuthorization,
            checkpointable_leaf,
        },
        document::Documents,
        task::TaskState,
        task_scheduler::{Registry, Scheduler, TickReservation},
    };
    use pi_rs_core::{Outcome, Tool, ToolContext, ToolSpec};
    use serde_json::json;
    use std::sync::Arc;

    fn global(call_id: u32) -> CodeModeDelivery {
        CodeModeDelivery {
            call_id,
            at_millis: 500,
            result: CodeModeDeliveryResult::Global {
                name: "load".into(),
                arguments: vec![json!(null)],
                outcome: json!({"ok":true,"value":call_id}),
            },
        }
    }

    struct JournalLeaf;

    #[async_trait::async_trait]
    impl Tool for JournalLeaf {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "journal_leaf".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }

        async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
            Outcome::Succeeded("child result".into())
        }
    }

    struct JournalTool;

    #[async_trait::async_trait]
    impl Tool for JournalTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "journal_fixture".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }

        async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
            unreachable!("the checkpointable entry point owns the journal")
        }
    }

    #[async_trait::async_trait]
    impl DurableAsyncTool for JournalTool {
        async fn execute_durable(
            &self,
            _: Value,
            _: ToolContext,
            resume: DurableToolResume,
            host: &dyn DurableTaskHost,
        ) -> Result<DurableToolStep, String> {
            let saved = host.code_mode_journal().await?;
            let initial = pi_rs_core::CodeModeStart {
                fingerprint: "first-script".into(),
                registered_discovery: false,
                mcp_search_names: None,
                script_tool_namespaces: None,
                started_at_millis: 450,
                random_seed: 7,
                timeout_millis: Some(150),
                max_output_tokens: 100,
                tools: vec![],
                namespaces: Vec::new(),
                output_schemas: Default::default(),
                store: json!({"initial":"store"}),
            };
            let mut candidate = initial.clone();
            if saved.revision() != 0 {
                candidate.started_at_millis = 800;
                candidate.random_seed = 23;
                candidate.timeout_millis = None;
                candidate.store = json!({"changed":"store"});
                let mut incompatible = candidate.clone();
                incompatible.fingerprint = "different-vm".into();
                assert!(host.code_mode_start(incompatible).await.is_err());
            }
            let start = host.code_mode_start(candidate).await?;
            assert_eq!(start, initial);
            assert_eq!(start.deadline_millis()?, Some(600));
            if let Some(checkpoint) = resume.checkpoint {
                let call: AsyncTaskCall = serde_json::from_value(checkpoint).unwrap();
                assert_eq!(resume.ended, [call.task_id()]);
                assert_eq!(saved.revision(), 2);
                let delivery = CodeModeDelivery {
                    call_id: 3,
                    at_millis: 530,
                    result: CodeModeDeliveryResult::Tool(call.clone()),
                };
                let committed = host
                    .commit_code_mode_journal(CodeModeJournalBatch {
                        expected_revision: 2,
                        deliveries: vec![delivery.clone()],
                        ..Default::default()
                    })
                    .await?;
                assert_eq!(committed.revision(), 3);
                assert_eq!(committed.entries()[2].delivery, delivery);
                assert_eq!(
                    host.child_result(&call).await?,
                    Some(AsyncTaskResult::Outcome(Outcome::Succeeded(
                        "child result".into()
                    )))
                );
                return Ok(DurableToolStep::Complete(Outcome::Succeeded(
                    "recovered".into(),
                )));
            }
            if saved.revision() == 0 {
                assert!(
                    host.commit_code_mode_journal(CodeModeJournalBatch {
                        deliveries: vec![global(1)],
                        ..Default::default()
                    })
                    .await
                    .is_err()
                );
                let committed = host
                    .commit_code_mode_journal(CodeModeJournalBatch {
                        expected_revision: 0,
                        acknowledgements: vec![CodeModeAcknowledgement {
                            sequence: 0,
                            issued: 2,
                        }],
                        deliveries: vec![global(2), global(1)],
                        ..Default::default()
                    })
                    .await?;
                assert_eq!(committed.revision(), 1);
                assert_eq!(committed.authorized_through(), 2);
                return Ok(DurableToolStep::Complete(Outcome::Succeeded(
                    "before recovery".into(),
                )));
            }

            assert_eq!(saved.first_issued(), Some(2));
            assert_eq!(
                saved
                    .entries()
                    .iter()
                    .map(|entry| &entry.delivery)
                    .collect::<Vec<_>>(),
                [&global(2), &global(1)]
            );
            for batch in [
                CodeModeJournalBatch {
                    expected_revision: 0,
                    acknowledgements: vec![CodeModeAcknowledgement {
                        sequence: 2,
                        issued: 3,
                    }],
                    deliveries: vec![],
                    ..Default::default()
                },
                CodeModeJournalBatch {
                    expected_revision: 1,
                    acknowledgements: vec![CodeModeAcknowledgement {
                        sequence: 0,
                        issued: 3,
                    }],
                    deliveries: vec![],
                    ..Default::default()
                },
                CodeModeJournalBatch {
                    expected_revision: 1,
                    acknowledgements: vec![CodeModeAcknowledgement {
                        sequence: 2,
                        issued: 3,
                    }],
                    deliveries: vec![global(2)],
                    ..Default::default()
                },
            ] {
                assert!(host.commit_code_mode_journal(batch).await.is_err());
                assert_eq!(host.code_mode_journal().await?, saved);
            }

            let committed = host
                .commit_code_mode_journal(CodeModeJournalBatch {
                    expected_revision: 1,
                    acknowledgements: vec![CodeModeAcknowledgement {
                        sequence: 2,
                        issued: 3,
                    }],
                    deliveries: vec![],
                    ..Default::default()
                })
                .await?;
            assert_eq!(committed.revision(), 2);
            assert_eq!(committed.entries()[1].issued_after, Some(3));
            let call = host
                .start_child_now("call-3", "journal_leaf", json!({}))
                .await?;
            let premature = CodeModeJournalBatch {
                expected_revision: 2,
                deliveries: vec![CodeModeDelivery {
                    call_id: 3,
                    at_millis: 530,
                    result: CodeModeDeliveryResult::Tool(call.clone()),
                }],
                ..Default::default()
            };
            assert!(host.commit_code_mode_journal(premature).await.is_err());
            assert_eq!(host.code_mode_journal().await?, committed);
            Ok(DurableToolStep::Park {
                checkpoint: serde_json::to_value(&call).unwrap(),
                wait: DurableWait::Any(vec![call]),
            })
        }
    }

    struct DeadlineFixture {
        name: &'static str,
        child: Option<&'static str>,
        timeout_millis: u64,
        invocations: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl Tool for DeadlineFixture {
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
            if arguments["value"].is_number() {
                arguments["intent"] = json!(format!("prepared-{}", arguments["value"]));
            }
            Ok(arguments)
        }

        fn nested_call_subject(
            &self,
            arguments: &Value,
        ) -> pi_rs_core::ExtensionResult<Option<serde_json::Map<String, Value>>> {
            let Some(intent) = arguments["intent"].as_str() else {
                return Ok(None);
            };
            let path = if arguments["value"] == 2 {
                "🧪".repeat(512)
            } else {
                intent.to_owned()
            };
            Ok(Some(serde_json::Map::from_iter([(
                "path".into(),
                json!(path),
            )])))
        }

        async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
            unreachable!("the deadline fixture uses the checkpointable host")
        }
    }

    #[async_trait::async_trait]
    impl DurableAsyncTool for DeadlineFixture {
        async fn execute_durable(
            &self,
            _: Value,
            _: ToolContext,
            resume: DurableToolResume,
            host: &dyn DurableTaskHost,
        ) -> Result<DurableToolStep, String> {
            self.invocations
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if let Some(checkpoint) = resume.checkpoint {
                let saved: Vec<AsyncTaskCall> = serde_json::from_value(checkpoint).unwrap();
                assert_eq!(resume.ended, [saved[0].task_id()]);
                return Ok(DurableToolStep::Complete(Outcome::Succeeded(
                    "child result".into(),
                )));
            }
            host.code_mode_start(pi_rs_core::CodeModeStart {
                fingerprint: self.name.into(),
                registered_discovery: false,
                mcp_search_names: None,
                script_tool_namespaces: None,
                started_at_millis: 0,
                random_seed: 1,
                timeout_millis: Some(self.timeout_millis),
                max_output_tokens: 100,
                tools: vec![],
                namespaces: Vec::new(),
                output_schemas: Default::default(),
                store: json!({}),
            })
            .await?;
            let children = if let Some(name) = self.child {
                vec![host.start_child_now("first-call", name, json!({})).await?]
            } else {
                vec![]
            };
            Ok(DurableToolStep::Park {
                checkpoint: serde_json::to_value(&children).unwrap(),
                wait: DurableWait::CodeMode(children),
            })
        }
    }

    #[test]
    fn parked_code_mode_deadline_wins_at_reservation_and_survives_recovery() {
        use crate::{task::WaitFor, task_store::TaskStore};
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Clone, Copy, PartialEq, Eq)]
        enum Child {
            None,
            Settled,
            Parked,
        }

        for (child, poll_at, first_reservation, reserve_at, timed_out) in [
            (Child::None, None, None, 100, true),
            (Child::Settled, Some(50), None, 99, false),
            (Child::Settled, Some(50), None, 100, true),
            (Child::Settled, Some(50), Some(99), 100, false),
            (Child::Settled, Some(100), Some(100), 49, true),
            (Child::Parked, None, None, 100, true),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("tasks.sqlite");
            let mut host = StandaloneNoHooksHost::open(
                &path,
                Registry::default(),
                UnhookedAuthorization::standalone_only(),
            )
            .unwrap();
            let (child_name, children) = match child {
                Child::None => (None, vec![]),
                Child::Settled => (
                    Some("journal_leaf"),
                    vec![
                        host.register_replay_safe_durable_tool(
                            checkpointable_leaf(Arc::new(JournalLeaf)),
                            "deadline-leaf-v1",
                            1,
                            vec![],
                            ReplaySafeAuthorization::host_attests_replay_safe(),
                        )
                        .unwrap(),
                    ],
                ),
                Child::Parked => (
                    Some("parked_child"),
                    vec![
                        host.register_replay_safe_durable_tool(
                            Arc::new(DeadlineFixture {
                                name: "parked_child",
                                child: None,
                                timeout_millis: 1000,
                                invocations: Arc::new(AtomicUsize::new(0)),
                            }),
                            "long-deadline-child-v1",
                            1,
                            vec![],
                            ReplaySafeAuthorization::host_attests_replay_safe(),
                        )
                        .unwrap(),
                    ],
                ),
            };
            let invocations = Arc::new(AtomicUsize::new(0));
            let parent = host
                .register_replay_safe_durable_tool(
                    Arc::new(DeadlineFixture {
                        name: "deadline_fixture",
                        child: child_name,
                        timeout_millis: 100,
                        invocations: invocations.clone(),
                    }),
                    "deadline-fixture-v1",
                    1,
                    children,
                    ReplaySafeAuthorization::host_attests_replay_safe(),
                )
                .unwrap();
            let parent_id = host.start_replay_safe_root(&parent, json!({}), 4).unwrap();
            let mut scheduler = host.into_scheduler_for_test();
            assert!(scheduler.tick(0).unwrap());
            let waiting = scheduler.get(parent_id).unwrap().unwrap();
            let TaskState::Waiting(WaitFor::TasksAnyUntil {
                children,
                until_millis: 100,
            }) = waiting.state()
            else {
                panic!("expected parked script: {:?}", waiting.state());
            };

            if let Some(poll_at) = poll_at {
                assert!(scheduler.tick(0).unwrap());
                assert!(scheduler.get(children[0]).unwrap().unwrap().is_terminal());
                let owner = scheduler.owner();
                let tasks = TaskStore::new(owner.store());
                let stored = tasks.load(parent_id).unwrap().unwrap();
                tasks.poll_wait(&stored, poll_at).unwrap();
                assert_eq!(
                    tasks
                        .load(parent_id)
                        .unwrap()
                        .unwrap()
                        .task
                        .child_wait_timed_out(),
                    poll_at == 100
                );
                if let Some(first_reservation) = first_reservation {
                    let TickReservation::Invocation(invocation) =
                        scheduler.reserve_tick(first_reservation).unwrap()
                    else {
                        panic!("expected the wake to have a reserved invocation");
                    };
                    drop(invocation);
                }
            } else {
                if child == Child::Parked {
                    assert!(scheduler.tick(0).unwrap());
                }
                let wake = scheduler.wake_snapshot(99).unwrap();
                assert!(!wake.active);
                assert_eq!(wake.at, Some(100));
            }
            let registry = scheduler.registry_snapshot();
            drop(scheduler);
            let mut scheduler = Scheduler::open(&path, registry).unwrap();
            for _ in 0..10 {
                if !scheduler.tick(reserve_at).unwrap() {
                    break;
                }
            }
            let result = if timed_out {
                Outcome::Failed("Script timed out: Execution timed out after 100 ms".into())
            } else {
                Outcome::Succeeded("child result".into())
            };
            assert_eq!(
                scheduler.get(parent_id).unwrap().unwrap().state(),
                &TaskState::Succeeded(serde_json::to_value(result).unwrap())
            );
            assert_eq!(
                invocations.load(Ordering::SeqCst),
                if timed_out { 1 } else { 2 }
            );
            if child == Child::Parked {
                assert_eq!(
                    scheduler.get(children[0]).unwrap().unwrap().state(),
                    &TaskState::Cancelled
                );
            }
        }
    }

    struct RoundBridgeTool {
        change_input: Arc<std::sync::atomic::AtomicBool>,
        finish_after_first: bool,
    }

    #[async_trait::async_trait]
    impl Tool for RoundBridgeTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "round_bridge".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }

        async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
            unreachable!("the fixture uses the ordinary checkpointable host")
        }

        async fn invoke_with_host(
            &self,
            _: Value,
            _: ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            host: Arc<dyn pi_rs_core::ToolHost>,
        ) -> Outcome {
            use pi_rs_core::{CodeModeCall, CodeModeNext, CodeModeRound};
            assert!(host.supports_code_mode_rounds());
            host.code_mode_start(pi_rs_core::CodeModeStart {
                fingerprint: "round-bridge".into(),
                registered_discovery: false,
                mcp_search_names: None,
                script_tool_namespaces: None,
                started_at_millis: 0,
                random_seed: 1,
                timeout_millis: None,
                max_output_tokens: 100,
                tools: host.tools(),
                namespaces: Vec::new(),
                output_schemas: Default::default(),
                store: json!({}),
            })
            .await
            .unwrap();
            let mut calls = [("slow_child", 1), ("fast_child", 2)]
                .into_iter()
                .map(|(name, value)| CodeModeCall {
                    name: name.into(),
                    arguments: json!({"value": value + u32::from(self.change_input.load(
                        std::sync::atomic::Ordering::SeqCst,
                    ))}),
                })
                .collect();
            let mut order = Vec::new();
            let mut pending_polls = 0;
            loop {
                let complete = order.len() == 2 || (self.finish_after_first && order.len() == 1);
                let result = host
                    .advance_code_mode(CodeModeRound {
                        delivered: order.len(),
                        calls: std::mem::take(&mut calls),
                        finished: complete,
                    })
                    .await;
                match result {
                    Ok(CodeModeNext::Running) => {
                        pending_polls += 1;
                        if pending_polls > 1000 {
                            return Outcome::Failed("Code Mode testing host did not park".into());
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                    }
                    Ok(CodeModeNext::Deliver { id, reply, .. }) => {
                        let pi_rs_core::NestedToolReply { outcome, subject } = *reply;
                        let Outcome::Failed(reason) = outcome else {
                            panic!("expected child deadline: {outcome:?}");
                        };
                        assert!(reason.contains(if id == 2 { "100 ms" } else { "200 ms" }));
                        match (id, subject) {
                            (1, Some(Ok(subject))) => {
                                assert_eq!(json!(subject), json!({"path":"prepared-1"}))
                            }
                            (2, Some(Err(reason))) => assert!(reason.contains("UTF-16")),
                            (id, subject) => {
                                panic!("unexpected settled subject for {id}: {subject:?}")
                            }
                        }
                        order.push(id);
                    }
                    Ok(CodeModeNext::Parked) => return Outcome::Skipped("VM has stopped".into()),
                    Ok(CodeModeNext::Finished) => return Outcome::Succeeded(format!("{order:?}")),
                    Err(error) => return Outcome::Failed(error),
                }
            }
        }
    }

    #[test]
    fn code_mode_round_bridge_replays_in_completion_order_without_readmitting_children() {
        use crate::async_task_tool::checkpointable_tool;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::time::Duration;

        fn drive(scheduler: &mut Scheduler, now: i64) {
            for _ in 0..32 {
                if !scheduler.tick(now).unwrap() {
                    return;
                }
            }
            panic!("Code Mode kept running without reaching a durable boundary");
        }

        for (change_input, finish_after_first) in [(false, false), (true, false), (false, true)] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("tasks.sqlite");
            let mut host = StandaloneNoHooksHost::open(
                &path,
                Registry::default(),
                UnhookedAuthorization::standalone_only(),
            )
            .unwrap();
            let invocations = Arc::new(AtomicUsize::new(0));
            let mut children = Vec::new();
            for (name, timeout_millis) in [("slow_child", 200), ("fast_child", 100)] {
                children.push(
                    host.register_replay_safe_durable_tool(
                        Arc::new(DeadlineFixture {
                            name,
                            child: None,
                            timeout_millis,
                            invocations: invocations.clone(),
                        }),
                        name,
                        1,
                        vec![],
                        ReplaySafeAuthorization::host_attests_replay_safe(),
                    )
                    .unwrap(),
                );
            }
            let changed = Arc::new(AtomicBool::new(false));
            let parent = host
                .register_replay_safe_durable_tool(
                    checkpointable_tool(
                        Arc::new(RoundBridgeTool {
                            change_input: changed.clone(),
                            finish_after_first,
                        }),
                        Duration::from_secs(1),
                    ),
                    "code-mode-round-bridge",
                    1,
                    children,
                    ReplaySafeAuthorization::host_attests_replay_safe(),
                )
                .unwrap();
            let root = host.start_replay_safe_root(&parent, json!({}), 4).unwrap();
            let mut scheduler = host.into_scheduler_for_test();
            drive(&mut scheduler, 0);
            let root_task = scheduler.get(root).unwrap().unwrap();
            let TaskState::Waiting(crate::task::WaitFor::TasksAnyUntil { children, .. }) =
                root_task.state()
            else {
                panic!("parent VM must park: {:?}", root_task.state());
            };
            let child_ids = children.clone();
            assert_eq!(child_ids.len(), 2);
            assert_eq!(invocations.load(Ordering::SeqCst), 2);

            drive(&mut scheduler, 100);
            if !finish_after_first {
                let owner = scheduler.owner();
                let doc = Documents::new(owner.store())
                    .get(&definition().address(root, KEY))
                    .unwrap()
                    .unwrap();
                let journal = CodeModeJournal::deserialize(Value::Object(doc.value)).unwrap();
                assert_eq!(journal.first_issued(), Some(2));
                assert_eq!(journal.entries()[0].delivery.call_id, 2);
                assert_eq!(journal.entries()[0].issued_after, Some(2));
                assert_eq!(journal.call_fingerprints().len(), 2);
            }
            let registry = scheduler.registry_snapshot();
            drop(scheduler);
            changed.store(change_input, Ordering::SeqCst);
            let mut scheduler = Scheduler::open(&path, registry).unwrap();
            drive(&mut scheduler, 200);
            let outcome = if change_input {
                Outcome::Failed("Code Mode replay diverged at call 1".into())
            } else if finish_after_first {
                assert_eq!(
                    scheduler.get(child_ids[0]).unwrap().unwrap().state(),
                    &TaskState::Cancelled
                );
                Outcome::Succeeded("[2]".into())
            } else {
                Outcome::Succeeded("[2, 1]".into())
            };
            assert_eq!(
                scheduler.get(root).unwrap().unwrap().state(),
                &TaskState::Succeeded(serde_json::to_value(outcome).unwrap())
            );
            assert_eq!(invocations.load(Ordering::SeqCst), 2);
            assert_eq!(scheduler.list().unwrap().len(), 3);
        }
    }

    struct ModelCapacityTool;

    #[async_trait::async_trait]
    impl Tool for ModelCapacityTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "model_capacity".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }

        async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
            unreachable!("the fixture must use the checkpointable host")
        }

        async fn invoke_with_host(
            &self,
            _: Value,
            _: ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            host: Arc<dyn pi_rs_core::ToolHost>,
        ) -> Outcome {
            use pi_rs_core::{
                CODE_MODE_MODEL_OPERATION, CodeModeCall, CodeModeNext, CodeModeRound, CodeModeStart,
            };

            host.code_mode_start(CodeModeStart {
                fingerprint: "model-capacity".into(),
                registered_discovery: false,
                mcp_search_names: None,
                script_tool_namespaces: None,
                started_at_millis: 0,
                random_seed: 1,
                timeout_millis: None,
                max_output_tokens: 100,
                tools: host.tools(),
                namespaces: Vec::new(),
                output_schemas: Default::default(),
                store: json!({}),
            })
            .await
            .unwrap();
            let mut calls = [
                "classify",
                "generateImages",
                "classify",
                "generateImages",
                "classify",
                "list",
                "resolve",
            ]
            .into_iter()
            .enumerate()
            .map(|(index, action)| CodeModeCall {
                name: CODE_MODE_MODEL_OPERATION.into(),
                arguments: json!({"index": index, "action": action}),
            })
            .collect();
            let mut delivered = 0;
            loop {
                match host
                    .advance_code_mode(CodeModeRound {
                        delivered,
                        calls: std::mem::take(&mut calls),
                        finished: delivered == 7,
                    })
                    .await
                {
                    Ok(CodeModeNext::Deliver { .. }) => delivered += 1,
                    Ok(CodeModeNext::Finished) => {
                        return Outcome::Succeeded("all model results".into());
                    }
                    Ok(CodeModeNext::Parked) => return Outcome::Skipped("parked".into()),
                    Ok(CodeModeNext::Running) => panic!("expected a durable wait or delivery"),
                    Err(reason) => return Outcome::Failed(reason),
                }
            }
        }
    }

    #[test]
    fn code_mode_defers_fifth_model_inference_without_holding_discovery() {
        use crate::async_task_tool::checkpointable_tool;
        use pi_rs_core::CODE_MODE_MODEL_OPERATION;
        use std::{
            sync::atomic::{AtomicUsize, Ordering},
            time::Duration,
        };

        fn drive(scheduler: &mut Scheduler, now: i64) {
            for _ in 0..64 {
                if !scheduler.tick(now).unwrap() {
                    return;
                }
            }
            panic!("model fixture kept running without a durable boundary");
        }

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("tasks.sqlite");
        let mut host = StandaloneNoHooksHost::open(
            &path,
            Registry::default(),
            UnhookedAuthorization::standalone_only(),
        )
        .unwrap();
        let invocations = Arc::new(AtomicUsize::new(0));
        let model = host
            .register_replay_safe_durable_tool(
                Arc::new(DeadlineFixture {
                    name: CODE_MODE_MODEL_OPERATION,
                    child: None,
                    timeout_millis: 100,
                    invocations: invocations.clone(),
                }),
                "model-capacity-child",
                1,
                vec![],
                ReplaySafeAuthorization::host_attests_replay_safe(),
            )
            .unwrap();
        let parent = host
            .register_replay_safe_durable_tool(
                checkpointable_tool(Arc::new(ModelCapacityTool), Duration::from_secs(1)),
                "model-capacity-parent",
                1,
                vec![model],
                ReplaySafeAuthorization::host_attests_replay_safe(),
            )
            .unwrap();
        let root = host.start_replay_safe_root(&parent, json!({}), 4).unwrap();
        let mut scheduler = host.into_scheduler_for_test();
        drive(&mut scheduler, 0);
        let mut admitted: Vec<_> = scheduler
            .list()
            .unwrap()
            .into_iter()
            .filter(|task| task.owner() == &crate::task::TaskOwner::Task(root))
            .map(|task| task.input()["index"].as_u64().unwrap())
            .collect();
        admitted.sort_unstable();
        assert_eq!(admitted, [0, 1, 2, 3, 5, 6]);
        assert_eq!(invocations.load(Ordering::SeqCst), 6);

        let registry = scheduler.registry_snapshot();
        drop(scheduler);
        let mut scheduler = Scheduler::open(&path, registry).unwrap();
        drive(&mut scheduler, 100);
        assert_eq!(
            scheduler.get(root).unwrap().unwrap().state(),
            &TaskState::Succeeded(
                serde_json::to_value(Outcome::Succeeded("all model results".into())).unwrap()
            )
        );
        assert_eq!(invocations.load(Ordering::SeqCst), 7);
        assert_eq!(scheduler.list().unwrap().len(), 8);
    }

    #[test]
    fn code_mode_releases_worker_capacity_before_admitted_children_can_run() {
        use crate::async_task_tool::checkpointable_tool;

        let directory = tempfile::tempdir().unwrap();
        let mut host = StandaloneNoHooksHost::open(
            directory.path().join("tasks.sqlite"),
            Registry::default(),
            UnhookedAuthorization::standalone_only(),
        )
        .unwrap();
        let mut children = Vec::new();
        for name in ["slow_child", "fast_child"] {
            children.push(
                host.register_replay_safe_durable_tool(
                    Arc::new(DeadlineFixture {
                        name,
                        child: None,
                        timeout_millis: 100,
                        invocations: Default::default(),
                    }),
                    name,
                    1,
                    vec![],
                    ReplaySafeAuthorization::host_attests_replay_safe(),
                )
                .unwrap(),
            );
        }
        let parent = host
            .register_replay_safe_durable_tool(
                checkpointable_tool(
                    Arc::new(RoundBridgeTool {
                        change_input: Default::default(),
                        finish_after_first: false,
                    }),
                    std::time::Duration::from_secs(2),
                ),
                "code-mode-parent-capacity",
                1,
                children,
                ReplaySafeAuthorization::host_attests_replay_safe(),
            )
            .unwrap();
        let roots: Vec<_> = (0..4)
            .map(|_| host.start_replay_safe_root(&parent, json!({}), 4).unwrap())
            .collect();
        let mut scheduler = host.into_scheduler_for_test();
        // Reserve all ordinary slots for parents before any child exists.
        let reservations: Vec<_> = (0..roots.len())
            .map(|_| {
                let TickReservation::Invocation(job) = scheduler.reserve_tick(0).unwrap() else {
                    panic!("expected a parent reservation")
                };
                assert!(roots.contains(&job.task_id()));
                job
            })
            .collect();
        for job in reservations {
            scheduler.settle_invocation(job.execute().unwrap()).unwrap();
        }
        for id in roots {
            let task = scheduler.get(id).unwrap().unwrap();
            let TaskState::Waiting(crate::task::WaitFor::TasksAnyUntil { children, .. }) =
                task.state()
            else {
                panic!(
                    "parent held an ordinary slot awaiting queued child work: {:?}",
                    task.state()
                );
            };
            assert_eq!(children.len(), 2);
            for child in children {
                assert_eq!(
                    scheduler.get(*child).unwrap().unwrap().state(),
                    &TaskState::Ready
                );
            }
        }
    }

    struct CatalogLeaf {
        name: &'static str,
        namespace: Option<&'static str>,
        original: Option<&'static str>,
    }

    #[async_trait::async_trait]
    impl Tool for CatalogLeaf {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: self.name.into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }

        fn script_tool_namespace(&self) -> Option<String> {
            self.namespace.map(str::to_owned)
        }

        fn script_tool_original_name(&self) -> Option<String> {
            self.original.map(str::to_owned)
        }

        async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
            Outcome::Succeeded("called catalog leaf".into())
        }
    }

    #[test]
    fn code_mode_replays_search_names_from_the_registered_catalog() {
        use crate::async_task_tool::checkpointable_tool;
        use pi_rs_core::Extension as _;

        const FLAT: &str = "mcp__long__server__very_long_path_to_the_current_active_42ab19cd";
        const FLAT_ORIGINAL: &str =
            "mcp__long__server__very_long_path_to_the_current_active_project__get__widget";
        const SCOPED: &str = "mcp__files__trimmed_8bd1f501";
        const SCOPED_ORIGINAL: &str = "mcp__files__search__notes";
        const NO_ALIAS: &str = "mcp__files__find__item";

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("tasks.sqlite");
        let mut host = StandaloneNoHooksHost::open(
            &path,
            Registry::default(),
            UnhookedAuthorization::standalone_only(),
        )
        .unwrap();
        let mut leaf = |name, namespace, original| {
            host.register_replay_safe_durable_tool(
                checkpointable_leaf(Arc::new(CatalogLeaf {
                    name,
                    namespace,
                    original,
                })),
                "codemode-catalog-leaf",
                1,
                vec![],
                ReplaySafeAuthorization::host_attests_replay_safe(),
            )
            .unwrap()
        };
        let flat = leaf(FLAT, Some("mcp__long__server"), Some(FLAT_ORIGINAL));
        let scoped = leaf(SCOPED, None, Some(SCOPED_ORIGINAL));
        let no_alias = leaf(NO_ALIAS, None, None);
        let script = pi_rs_extensions::codemode::Codemode::default()
            .tools()
            .pop()
            .unwrap();
        let parent = host
            .register_replay_safe_durable_tool(
                checkpointable_tool(script, std::time::Duration::from_secs(30)),
                "codemode-catalog-parent",
                1,
                vec![flat],
                ReplaySafeAuthorization::host_attests_replay_safe(),
            )
            .unwrap();
        let mut registry = host.registry_snapshot();
        registry
            .set_child_namespace(&parent, "mcp__files", false, vec![scoped, no_alias])
            .unwrap();
        host.replace_registry(registry.clone()).unwrap();
        let root = host
            .start_replay_safe_root(
                &parent,
                json!({"code":r#"
                    const [flat] = await searchTools("get😀widget", {namespace:"mcp__long__server"});
                    const [scoped] = await searchTools("search😀notes", {namespace:"mcp__files"});
                    const [noAlias] = await searchTools("find😀item", {namespace:"mcp__files"});
                    const result = await tools[flat.name]({});
                    return [flat.name, scoped.name, noAlias.name, result].join(" ");
                "#}),
                4,
            )
            .unwrap();
        let mut scheduler = host.into_scheduler_for_test();
        assert!(scheduler.tick(0).unwrap());
        assert!(matches!(
            scheduler.get(root).unwrap().unwrap().state(),
            TaskState::Waiting(_)
        ));
        {
            let owner = scheduler.owner();
            let saved = Documents::new(owner.store())
                .get(&start_definition().address(root, START_KEY))
                .unwrap()
                .unwrap();
            let start = StartDocument::deserialize(Value::Object(saved.value))
                .unwrap()
                .start
                .unwrap();
            assert_eq!(
                start.mcp_search_names.unwrap(),
                BTreeMap::from([
                    (FLAT.into(), FLAT_ORIGINAL.into()),
                    (SCOPED.into(), SCOPED_ORIGINAL.into()),
                    (NO_ALIAS.into(), NO_ALIAS.into()),
                ])
            );
        }
        drop(scheduler);
        registry
            .set_child_namespace(&parent, "mcp__files", false, vec![])
            .unwrap();
        let mut scheduler = Scheduler::open(&path, registry).unwrap();
        for _ in 0..8 {
            if !scheduler.tick(0).unwrap() {
                break;
            }
        }
        let task = scheduler.get(root).unwrap().unwrap();
        let TaskState::Succeeded(value) = task.state() else {
            panic!("script did not settle: {:?}", task.state());
        };
        let outcome: Outcome = serde_json::from_value(value.clone()).unwrap();
        assert!(
            outcome
                .tool_content()
                .contains(&format!("{FLAT} {SCOPED} {NO_ALIAS} called catalog leaf")),
            "{outcome:?}"
        );
    }

    struct NamespaceRoundTool;

    #[async_trait::async_trait]
    impl Tool for NamespaceRoundTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "namespace_vm".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }

        async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
            unreachable!("the fixture uses the ordinary checkpointable host")
        }

        async fn invoke_with_host(
            &self,
            input: Value,
            _: ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            host: Arc<dyn pi_rs_core::ToolHost>,
        ) -> Outcome {
            use pi_rs_core::{CodeModeCall, CodeModeNext, CodeModeRound};
            let start = host
                .code_mode_start(pi_rs_core::CodeModeStart {
                    fingerprint: "namespace-round".into(),
                    registered_discovery: false,
                    mcp_search_names: None,
                    script_tool_namespaces: None,
                    started_at_millis: input["started"].as_i64().unwrap(),
                    random_seed: 1,
                    timeout_millis: input["timeout"].as_u64(),
                    max_output_tokens: 100,
                    tools: host.tools(),
                    namespaces: host.code_mode_namespaces().to_vec(),
                    output_schemas: Default::default(),
                    store: json!({}),
                })
                .await
                .unwrap();
            assert!(
                start
                    .namespaces
                    .iter()
                    .any(|ns| ns.name == "mcp__files" && ns.pending)
            );
            let mut calls = vec![CodeModeCall {
                name: "mcp__files__search_files".into(),
                arguments: json!({}),
            }];
            if input["mixed"] == true {
                calls.push(CodeModeCall {
                    name: "fast_child".into(),
                    arguments: json!({}),
                });
            }
            let issued = calls.len();
            let mut received = Vec::new();
            loop {
                let next = host
                    .advance_code_mode(CodeModeRound {
                        delivered: received.len(),
                        calls: std::mem::take(&mut calls),
                        finished: received.len() == issued,
                    })
                    .await;
                match next {
                    Ok(CodeModeNext::Running) => {
                        tokio::time::sleep(std::time::Duration::from_millis(1)).await
                    }
                    Ok(CodeModeNext::Deliver { id, reply, .. }) => {
                        received.push((id, reply.outcome))
                    }
                    Ok(CodeModeNext::Parked) => return Outcome::Skipped("VM has stopped".into()),
                    Ok(CodeModeNext::Finished) => {
                        return Outcome::Structured {
                            data: serde_json::to_value(received).unwrap(),
                            attachments: vec![],
                        };
                    }
                    Err(error) => return Outcome::Failed(error),
                }
            }
        }
    }

    struct PublishedNamespaceTool;

    #[async_trait::async_trait]
    impl Tool for PublishedNamespaceTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "mcp__files__Search-Files".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }

        async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
            Outcome::Succeeded("published tool".into())
        }
    }

    #[test]
    fn code_mode_waits_for_children_and_namespace_publication_or_expiry_after_reopen() {
        use crate::{async_task_tool::checkpointable_tool, task::WaitFor, task_store::TaskStore};

        fn drive(scheduler: &mut Scheduler, now: i64) {
            for _ in 0..32 {
                if !scheduler.tick(now).unwrap() {
                    return;
                }
            }
            panic!("namespace fixture did not reach a durable boundary");
        }

        // Each covers a different reason to wake the combined wait: a child,
        // a registry update, expiry of the lookup, or the full script timeout.
        for (mixed, publish, timeout, withdraw) in [
            (true, true, None, false),
            (false, false, Some(120_000), false),
            (false, false, Some(10_000), false),
            (false, true, None, true),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("tasks.sqlite");
            let mut host = StandaloneNoHooksHost::open(
                &path,
                Registry::default(),
                UnhookedAuthorization::standalone_only(),
            )
            .unwrap();
            let leaf = host
                .register_replay_safe_durable_tool(
                    Arc::new(DeadlineFixture {
                        name: "fast_child",
                        child: None,
                        timeout_millis: 100,
                        invocations: Default::default(),
                    }),
                    "namespace-vm-fast-child",
                    1,
                    vec![],
                    ReplaySafeAuthorization::host_attests_replay_safe(),
                )
                .unwrap();
            let late = host
                .register_replay_safe_durable_tool(
                    checkpointable_leaf(Arc::new(PublishedNamespaceTool)),
                    "namespace-vm-publication",
                    1,
                    vec![],
                    ReplaySafeAuthorization::host_attests_replay_safe(),
                )
                .unwrap();
            let parent = host
                .register_replay_safe_durable_tool(
                    checkpointable_tool(
                        Arc::new(NamespaceRoundTool),
                        std::time::Duration::from_secs(2),
                    ),
                    "namespace-vm-parent",
                    1,
                    vec![leaf],
                    ReplaySafeAuthorization::host_attests_replay_safe(),
                )
                .unwrap();
            let mut registry = host.registry_snapshot();
            registry
                .set_child_namespace(&parent, "mcp__files", true, vec![])
                .unwrap();
            host.replace_registry(registry.clone()).unwrap();
            let started = crate::runtime::wall_time_millis();
            let root = host
                .start_replay_safe_root(
                    &parent,
                    json!({"started":started,"timeout":timeout,"mixed":mixed}),
                    4,
                )
                .unwrap();
            let mut scheduler = host.into_scheduler_for_test();
            drive(&mut scheduler, 0);
            let task = scheduler.get(root).unwrap().unwrap();
            let TaskState::Waiting(WaitFor::TasksAnyOrRegistry {
                children,
                registry_until_millis,
                until_millis,
                ..
            }) = task.state()
            else {
                panic!("expected a combined wait: {:?}", task.state());
            };
            let registry_deadline = *registry_until_millis;
            assert_eq!(children.len(), usize::from(mixed));
            if mixed {
                assert!(until_millis.is_some_and(|deadline| deadline >= started + 2_000));
            } else {
                assert_eq!(*until_millis, timeout.map(|ms| started + ms));
            }
            if mixed {
                drive(&mut scheduler, 100);
                let parked = scheduler.get(root).unwrap().unwrap();
                assert!(
                    matches!(parked.state(), TaskState::Waiting(WaitFor::TasksAnyOrRegistry { children, registry_until_millis, .. })
                    if children.is_empty() && *registry_until_millis == registry_deadline)
                );
                let owner = scheduler.owner();
                let doc = Documents::new(owner.store())
                    .get(&definition().address(root, KEY))
                    .unwrap()
                    .unwrap();
                let journal = CodeModeJournal::deserialize(Value::Object(doc.value)).unwrap();
                assert_eq!(journal.entries()[0].delivery.call_id, 2);
            }

            let registry_at_park = scheduler.registry_snapshot();
            drop(scheduler);
            let mut scheduler = Scheduler::open(&path, registry_at_park).unwrap();
            drive(&mut scheduler, 100);
            assert!(
                matches!(scheduler.get(root).unwrap().unwrap().state(), TaskState::Waiting(WaitFor::TasksAnyOrRegistry { registry_until_millis, .. })
                if *registry_until_millis == registry_deadline)
            );
            if publish {
                registry
                    .set_child_namespace(&parent, "mcp__files", false, vec![late])
                    .unwrap();
                scheduler.replace_registry(registry.clone()).unwrap();
                if withdraw {
                    let mut admitted = None;
                    for _ in 0..10 {
                        let owner = scheduler.owner();
                        if let Some((child, deadline)) = crate::keyed_child::admitted_tool_child(
                            owner.store(),
                            root,
                            "code-mode-1",
                            Some("mcp__files"),
                            "mcp__files__search_files",
                            &json!({}),
                        )
                        .unwrap()
                            && scheduler.get(child).unwrap().unwrap().is_terminal()
                        {
                            admitted = Some((child, deadline));
                            break;
                        }
                        assert!(scheduler.tick(100).unwrap());
                    }
                    let (child, deadline) =
                        admitted.expect("namespace child must settle before withdrawal");
                    assert!(matches!(
                        scheduler.get(child).unwrap().unwrap().state(),
                        TaskState::Succeeded(_)
                    ));
                    {
                        let parent = scheduler.get(root).unwrap().unwrap();
                        assert!(
                            matches!(parent.state(), TaskState::Waiting(WaitFor::TasksAnyUntil {
                            until_millis, ..
                        }) if Some(*until_millis) == deadline)
                        );
                    }
                    registry
                        .set_child_namespace(&parent, "mcp__files", false, vec![])
                        .unwrap();
                    drop(scheduler);
                    scheduler = Scheduler::open(&path, registry).unwrap();
                }
                drive(&mut scheduler, 100);
            } else {
                let owner = scheduler.owner();
                let tasks = TaskStore::new(owner.store());
                let saved = tasks.load(root).unwrap().unwrap();
                let expiry = (started + timeout.unwrap()).min(registry_deadline);
                tasks.poll_wait(&saved, expiry).unwrap();
                let woken = tasks.load(root).unwrap().unwrap();
                assert_eq!(
                    woken.task.child_wait_timed_out(),
                    expiry < registry_deadline
                );
                if expiry == registry_deadline {
                    assert_eq!(
                        woken.task.registry_wake(),
                        Some(crate::task::RegistryWake::Deadline)
                    );
                }
                // Wall clock backing the resolver is still before expiry.
                // The previously committed wake must carry the chosen reason.
                drive(&mut scheduler, 100);
            }
            let task = scheduler.get(root).unwrap().unwrap();
            let TaskState::Succeeded(value) = task.state() else {
                panic!("script did not settle: {:?}", task.state());
            };
            let result: Outcome = serde_json::from_value(value.clone()).unwrap();
            if timeout == Some(10_000) {
                assert_eq!(
                    result,
                    Outcome::Failed("Script timed out: Execution timed out after 10000 ms".into())
                );
            } else {
                let Outcome::Structured { data, .. } = result else {
                    panic!("{result:?}")
                };
                let values: Vec<(u32, Outcome)> = serde_json::from_value(data).unwrap();
                if mixed {
                    assert_eq!(
                        values,
                        vec![
                            (
                                2,
                                Outcome::Failed(
                                    "Script timed out: Execution timed out after 100 ms".into()
                                )
                            ),
                            (1, Outcome::Succeeded("published tool".into())),
                        ]
                    );
                } else if withdraw {
                    assert_eq!(
                        values,
                        vec![(1, Outcome::Succeeded("published tool".into()))]
                    );
                } else {
                    assert_eq!(values, vec![(1, Outcome::Failed(
                        "Tool mcp__files__search_files is not available: mcp__files is still connecting after a minute".into(),
                    ))]);
                }
            }
        }
    }

    struct SettledBeforeDeadline;

    #[async_trait::async_trait]
    impl Tool for SettledBeforeDeadline {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "slow_child".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }

        async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
            Outcome::Succeeded("already settled".into())
        }
    }

    struct ChildFailureRoundTool {
        child_settles: bool,
    }

    #[async_trait::async_trait]
    impl Tool for ChildFailureRoundTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "child_failure_round".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }

        async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
            unreachable!("the fixture uses the ordinary checkpointable host")
        }

        async fn invoke_with_host(
            &self,
            _: Value,
            _: ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            host: Arc<dyn pi_rs_core::ToolHost>,
        ) -> Outcome {
            use pi_rs_core::{CodeModeCall, CodeModeNext, CodeModeRound, CodeModeStart};
            host.code_mode_start(CodeModeStart {
                fingerprint: "child-failure-round".into(),
                registered_discovery: false,
                mcp_search_names: None,
                script_tool_namespaces: None,
                started_at_millis: crate::runtime::wall_time_millis(),
                random_seed: 1,
                timeout_millis: None,
                max_output_tokens: 100,
                tools: host.tools(),
                namespaces: vec![],
                output_schemas: Default::default(),
                store: json!({}),
            })
            .await
            .unwrap();
            for (delivered, name, arguments) in [
                (0, "journal_leaf", json!(42)),
                (1, "slow_child", json!({})),
                (2, "journal_leaf", json!({})),
            ] {
                let mut calls = vec![CodeModeCall {
                    name: name.into(),
                    arguments,
                }];
                loop {
                    match host
                        .advance_code_mode(CodeModeRound {
                            delivered,
                            calls: std::mem::take(&mut calls),
                            finished: false,
                        })
                        .await
                    {
                        Ok(CodeModeNext::Deliver { id, reply, .. }) => {
                            assert_eq!(id as usize, delivered + 1);
                            match (id, reply.outcome) {
                                (1, Outcome::Failed(reason))
                                    if reason.contains("schema, or input") => {}
                                (2, Outcome::Unknown(reason))
                                    if !self.child_settles
                                        && reason
                                            == "nested tool did not settle before its deadline" => {
                                }
                                (2, Outcome::Succeeded(text))
                                    if self.child_settles && text == "already settled" => {}
                                (3, Outcome::Succeeded(text)) if text == "child result" => {}
                                (_, outcome) => panic!("unexpected call outcome {id}: {outcome:?}"),
                            }
                            break;
                        }
                        Ok(CodeModeNext::Parked) => return Outcome::Skipped("VM parked".into()),
                        Ok(CodeModeNext::Running) => {
                            tokio::time::sleep(std::time::Duration::from_millis(1)).await
                        }
                        Ok(CodeModeNext::Finished) => {
                            return Outcome::Failed(
                                "Code Mode finished before all child calls".into(),
                            );
                        }
                        Err(reason) => return Outcome::Failed(reason),
                    }
                }
            }
            assert!(matches!(
                host.advance_code_mode(CodeModeRound {
                    delivered: 3,
                    calls: vec![],
                    finished: true,
                })
                .await,
                Ok(CodeModeNext::Finished)
            ));
            Outcome::Succeeded("continued".into())
        }
    }

    #[test]
    fn code_mode_round_replays_child_admission_error_and_preserves_nested_timeout() {
        exercise_child_deadline_after_reopen(false);
    }

    #[test]
    fn code_mode_round_preserves_settled_child_when_parent_resumes_after_call_deadline() {
        exercise_child_deadline_after_reopen(true);
    }

    fn exercise_child_deadline_after_reopen(child_settles: bool) {
        use crate::{async_task_tool::checkpointable_tool, task::WaitFor, task_store::TaskStore};
        use std::{sync::atomic::Ordering, time::Duration};

        fn drive(scheduler: &mut Scheduler, now: i64) {
            for _ in 0..32 {
                if !scheduler.tick(now).unwrap() {
                    return;
                }
            }
            panic!("Code Mode did not reach a durable boundary");
        }

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("tasks.sqlite");
        let mut host = StandaloneNoHooksHost::open(
            &path,
            Registry::default(),
            UnhookedAuthorization::standalone_only(),
        )
        .unwrap();
        let started = crate::runtime::wall_time_millis();
        let invocations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let slow: Arc<dyn DurableAsyncTool> = if child_settles {
            checkpointable_leaf(Arc::new(SettledBeforeDeadline))
        } else {
            Arc::new(DeadlineFixture {
                name: "slow_child",
                child: None,
                timeout_millis: u64::try_from(started).unwrap() + 600_000,
                invocations: invocations.clone(),
            })
        };
        let slow = host
            .register_replay_safe_durable_tool(
                slow,
                "slow-child-v1",
                1,
                vec![],
                ReplaySafeAuthorization::host_attests_replay_safe(),
            )
            .unwrap();
        let fast = host
            .register_replay_safe_durable_tool(
                checkpointable_leaf(Arc::new(JournalLeaf)),
                "journal-leaf-v1",
                1,
                vec![],
                ReplaySafeAuthorization::host_attests_replay_safe(),
            )
            .unwrap();
        let parent = host
            .register_replay_safe_durable_tool(
                checkpointable_tool(
                    Arc::new(ChildFailureRoundTool { child_settles }),
                    Duration::from_secs(60),
                ),
                "child-failure-round-v1",
                1,
                vec![slow, fast],
                ReplaySafeAuthorization::host_attests_replay_safe(),
            )
            .unwrap();
        let root = host.start_replay_safe_root(&parent, json!({}), 4).unwrap();
        let mut scheduler = host.into_scheduler_for_test();
        assert!(scheduler.tick(started).unwrap());
        let parked = scheduler.get(root).unwrap().unwrap();
        let TaskState::Waiting(WaitFor::TasksAnyUntil {
            children,
            until_millis,
        }) = parked.state()
        else {
            panic!(
                "the valid child must park after the rejected call: {:?}",
                parked.state()
            );
        };
        let [child] = children.as_slice() else {
            panic!("expected one admitted child");
        };
        let child = *child;
        let cutoff = *until_millis;
        assert!(cutoff >= started + 60_000);
        if child_settles {
            // Let only the admitted child settle. The parent does not receive
            // a worker again until its deadline wake has been committed.
            for _ in 0..8 {
                if scheduler.get(child).unwrap().unwrap().is_terminal() {
                    break;
                }
                assert!(scheduler.tick(started).unwrap());
            }
            assert!(matches!(
                scheduler.get(child).unwrap().unwrap().state(),
                TaskState::Succeeded(_)
            ));
        } else {
            drive(&mut scheduler, started);
            assert_eq!(invocations.load(Ordering::SeqCst), 1);
        }
        let registry = scheduler.registry_snapshot();
        {
            let owner = scheduler.owner();
            let journal = Documents::new(owner.store())
                .get(&definition().address(root, KEY))
                .unwrap()
                .unwrap();
            let journal = CodeModeJournal::deserialize(Value::Object(journal.value)).unwrap();
            assert!(matches!(
                journal.entries()[0].delivery.result,
                CodeModeDeliveryResult::ChildRejected(_)
            ));
            assert_eq!(journal.child_deadline(2), Some(cutoff));
            let tasks = TaskStore::new(owner.store());
            let saved = tasks.load(root).unwrap().unwrap();
            tasks.poll_wait(&saved, cutoff).unwrap();
            assert!(
                tasks
                    .load(root)
                    .unwrap()
                    .unwrap()
                    .task
                    .child_wait_timed_out()
            );
        }
        drop(scheduler);
        let mut scheduler = Scheduler::open(&path, registry).unwrap();
        // Reopen before the persisted deadline on the test clock. The committed
        // wake carries the time boundary, and the VM can still observe a settled child.
        drive(&mut scheduler, started);
        assert_eq!(
            scheduler.get(root).unwrap().unwrap().state(),
            &TaskState::Succeeded(
                serde_json::to_value(Outcome::Succeeded("continued".into())).unwrap()
            )
        );
        if child_settles {
            assert!(matches!(
                scheduler.get(child).unwrap().unwrap().state(),
                TaskState::Succeeded(_)
            ));
        } else {
            assert_eq!(
                scheduler.get(child).unwrap().unwrap().state(),
                &TaskState::Cancelled
            );
            assert_eq!(invocations.load(Ordering::SeqCst), 1);
        }
        assert_eq!(scheduler.list().unwrap().len(), 3);
    }

    struct StartupBridgeTool;

    #[async_trait::async_trait]
    impl Tool for StartupBridgeTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "startup_bridge".into(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }

        async fn invoke(&self, _: Value, _: ToolContext) -> Outcome {
            unreachable!("the ordinary tool must receive the checkpointable host")
        }

        async fn invoke_with_host(
            &self,
            _: Value,
            _: ToolContext,
            _: Option<&pi_rs_core::ExtensionState>,
            host: Arc<dyn pi_rs_core::ToolHost>,
        ) -> Outcome {
            assert!(host.supports_code_mode_start());
            let start = pi_rs_core::CodeModeStart {
                fingerprint: "bridge-script".into(),
                registered_discovery: false,
                mcp_search_names: None,
                script_tool_namespaces: None,
                started_at_millis: 100,
                random_seed: 5,
                timeout_millis: Some(25),
                max_output_tokens: 100,
                tools: host.tools(),
                namespaces: Vec::new(),
                output_schemas: Default::default(),
                store: json!({}),
            };
            let first = host.code_mode_start(start.clone()).await.unwrap();
            let next = host
                .code_mode_start(pi_rs_core::CodeModeStart {
                    started_at_millis: 999,
                    ..start
                })
                .await
                .unwrap();
            assert_eq!(next, first);
            let rounds = pi_rs_core::CodeModeStart {
                fingerprint: "bridge-script-with-rounds".into(),
                ..next.clone()
            };
            assert!(host.code_mode_start(rounds.clone()).await.is_err());
            assert!(
                host.code_mode_start_compatible(rounds.clone(), Some("different-script".into()),)
                    .await
                    .is_err()
            );
            let resumed = host
                .code_mode_start_compatible(rounds, Some(first.fingerprint.clone()))
                .await
                .unwrap();
            assert_eq!(resumed, first);
            assert_eq!(resumed.deadline_millis().unwrap(), Some(125));
            Outcome::Succeeded("bridged".into())
        }
    }

    #[test]
    fn code_mode_startup_uses_the_ordinary_checkpointable_host_bridge() {
        let directory = tempfile::tempdir().unwrap();
        let mut host = StandaloneNoHooksHost::open(
            directory.path().join("tasks.sqlite"),
            Registry::default(),
            UnhookedAuthorization::standalone_only(),
        )
        .unwrap();
        let root = host
            .register_replay_safe_durable_tool(
                crate::async_task_tool::checkpointable_tool(
                    Arc::new(StartupBridgeTool),
                    std::time::Duration::from_secs(1),
                ),
                "startup-bridge-v1",
                1,
                vec![],
                ReplaySafeAuthorization::host_attests_replay_safe(),
            )
            .unwrap();
        let task = host.start_replay_safe_root(&root, json!({}), 4).unwrap();
        let mut scheduler = host.into_scheduler_for_test();
        for _ in 0..8 {
            if !scheduler.tick(0).unwrap() {
                break;
            }
        }
        assert_eq!(
            scheduler.get(task).unwrap().unwrap().state(),
            &TaskState::Succeeded(
                serde_json::to_value(Outcome::Succeeded("bridged".into())).unwrap()
            ),
        );
    }

    #[test]
    fn delivery_journal_survives_reopen_before_handler_settlement() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("tasks.sqlite");
        let mut host = StandaloneNoHooksHost::open(
            &path,
            Registry::default(),
            UnhookedAuthorization::standalone_only(),
        )
        .unwrap();
        let leaf = host
            .register_replay_safe_durable_tool(
                checkpointable_leaf(Arc::new(JournalLeaf)),
                "journal-leaf-v1",
                1,
                vec![],
                ReplaySafeAuthorization::host_attests_replay_safe(),
            )
            .unwrap();
        let parent = host
            .register_replay_safe_durable_tool(
                Arc::new(JournalTool),
                "journal-fixture-v1",
                1,
                vec![leaf],
                ReplaySafeAuthorization::host_attests_replay_safe(),
            )
            .unwrap();
        let task = host.start_replay_safe_root(&parent, json!({}), 4).unwrap();
        let mut scheduler = host.into_scheduler_for_test();
        let TickReservation::Invocation(invocation) = scheduler.reserve_tick(0).unwrap() else {
            panic!("expected the first invocation");
        };
        let finished = invocation.execute().unwrap();
        assert_eq!(
            scheduler.get(task).unwrap().unwrap().state(),
            &TaskState::Running
        );
        let address = definition().address(task, KEY);
        let startup = start_definition().address(task, START_KEY);
        let owner = scheduler.owner();
        let startup_doc = Documents::new(owner.store())
            .get(&startup)
            .unwrap()
            .unwrap();
        let startup_snapshot =
            StartDocument::deserialize(Value::Object(startup_doc.value)).unwrap();
        assert_eq!(
            startup_snapshot.start.unwrap().deadline_millis().unwrap(),
            Some(600)
        );
        let document = Documents::new(owner.store())
            .get(&address)
            .unwrap()
            .unwrap();
        let saved = CodeModeJournal::deserialize(Value::Object(document.value)).unwrap();
        assert_eq!(saved.revision(), 1);
        assert_eq!(saved.first_issued(), Some(2));
        assert_eq!(saved.entries().len(), 2);

        let registry = scheduler.registry_snapshot();
        drop(finished);
        drop(owner);
        drop(scheduler);
        let mut scheduler = Scheduler::open(&path, registry).unwrap();
        for _ in 0..8 {
            if !scheduler.tick(0).unwrap() {
                break;
            }
        }
        assert_eq!(
            scheduler.get(task).unwrap().unwrap().state(),
            &TaskState::Succeeded(
                serde_json::to_value(Outcome::Succeeded("recovered".into())).unwrap()
            ),
        );
        assert!(
            Documents::new(scheduler.owner().store())
                .get(&startup)
                .unwrap()
                .is_none()
        );
        assert!(
            Documents::new(scheduler.owner().store())
                .get(&address)
                .unwrap()
                .is_none()
        );
    }
}
