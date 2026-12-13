//! A single VM attempt replays the journal before admitting keyed child calls.

use crate::async_task_tool::{
    AsyncTaskCall, CodeModeChild, DurableTaskHost, DurableWait, FOREGROUND_SUBAGENT,
    ForegroundSubagent, NamespacedChild, NamespacedChildRequest, ordinary_child_outcome,
};
use crate::code_mode_journal::{
    CodeModeAcknowledgement, CodeModeDelivery, CodeModeDeliveryResult, CodeModeJournal,
    CodeModeJournalBatch,
};
use pi_rs_core::{
    CODE_MODE_INFERENCE_LIMIT, CODE_MODE_MODEL_OPERATION, CodeModeCall, CodeModeNext,
    CodeModeRound, CodeModeStart, Outcome,
};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};

pub(crate) enum DispatchNext {
    Vm(CodeModeNext),
    Park(DurableWait),
}

pub(crate) struct CodeModeDispatch {
    journal: CodeModeJournal,
    sequence: usize,
    staged: BTreeMap<u32, CodeModeCall>,
    fingerprints: Vec<String>,
    delivered: HashSet<u32>,
    active: BTreeMap<u32, CodeModeChild>,
    model_inference: HashSet<u32>,
    expired_foreground: HashSet<u32>,
    last_clock: i64,
    deadline: Option<(i64, u64)>,
    finished: bool,
    direct_tools: HashSet<String>,
    namespace_tools: BTreeMap<String, String>,
    pending_namespaces: Vec<String>,
    rejected: BTreeMap<u32, CodeModeDeliveryResult>,
}

impl CodeModeDispatch {
    pub(crate) async fn load(
        host: &dyn DurableTaskHost,
        start: &CodeModeStart,
    ) -> Result<Self, String> {
        let journal = host.code_mode_journal().await?;
        if journal.call_fingerprints().len() != journal.authorized_through() as usize {
            return Err("Code Mode journal is missing call identities".into());
        }
        // A wake may have committed before the clock moved backward. Apply its
        // proof only to deadlines already established before this invocation.
        let expired_foreground = host
            .code_mode_submission_deadline_reached()
            .into_iter()
            .flat_map(|cutoff| journal.foreground_deadlines_reached(cutoff))
            .collect();
        Ok(Self {
            journal,
            sequence: 0,
            staged: BTreeMap::new(),
            fingerprints: Vec::new(),
            delivered: HashSet::new(),
            active: BTreeMap::new(),
            model_inference: HashSet::new(),
            expired_foreground,
            last_clock: start.started_at_millis,
            deadline: start.deadline_millis()?.zip(start.timeout_millis),
            finished: false,
            direct_tools: start.tools.iter().map(|tool| tool.name.clone()).collect(),
            namespace_tools: start
                .namespaces
                .iter()
                .flat_map(|namespace| {
                    namespace
                        .tools
                        .iter()
                        .map(|tool| (tool.name.clone(), namespace.name.clone()))
                })
                .collect(),
            pending_namespaces: start
                .namespaces
                .iter()
                .filter(|namespace| namespace.pending)
                .map(|namespace| namespace.name.clone())
                .collect(),
            rejected: BTreeMap::new(),
        })
    }

    fn namespace_for(&self, name: &str) -> Option<String> {
        if self.direct_tools.contains(name) {
            return None;
        }
        if let Some(namespace) = self.namespace_tools.get(name) {
            return Some(namespace.clone());
        }
        self.pending_namespaces
            .iter()
            .filter(|namespace| {
                name.strip_prefix(namespace.as_str())
                    .and_then(|suffix| suffix.strip_prefix("__"))
                    .is_some_and(|suffix| !suffix.is_empty())
            })
            .max_by_key(|namespace| namespace.len())
            .cloned()
    }

    pub(crate) async fn advance(
        &mut self,
        host: &dyn DurableTaskHost,
        foreground: Option<(&ForegroundSubagent, std::time::Duration)>,
        round: CodeModeRound,
    ) -> Result<DispatchNext, String> {
        check_deadline(self.deadline)?;
        if self.finished || round.delivered != self.sequence {
            return Err("Code Mode acknowledged the wrong delivery".into());
        }
        let issued = self
            .fingerprints
            .len()
            .checked_add(round.calls.len())
            .and_then(|count| u32::try_from(count).ok())
            .ok_or("Code Mode call sequence exhausted")?;
        if issued as usize - self.delivered.len() > 256 {
            return Err("Code Mode has more than 256 outstanding calls".into());
        }

        let expected = self.journal.call_fingerprints();
        for (index, call) in (self.fingerprints.len()..).zip(round.calls) {
            let encoded = serde_json::to_vec(&call).map_err(|error| error.to_string())?;
            let identity = format!("{:x}", Sha256::digest(&encoded));
            if expected.get(index).is_some_and(|saved| saved != &identity) {
                return Err(format!("Code Mode replay diverged at call {}", index + 1));
            }
            self.fingerprints.push(identity);
            self.staged.insert(index as u32 + 1, call);
        }
        let acknowledged = if self.sequence == 0 {
            self.journal.first_issued()
        } else {
            self.journal.entries()[self.sequence - 1].issued_after
        };
        if acknowledged.is_some_and(|saved| saved != issued) {
            return Err("Code Mode replay diverged in issued call count".into());
        }
        if round.finished {
            if acknowledged.is_some() || self.sequence != self.journal.entries().len() {
                return Err("Code Mode replay ended before its original execution".into());
            }
            self.finished = true;
            return Ok(DispatchNext::Vm(CodeModeNext::Finished));
        }
        if acknowledged.is_none() {
            let new_identities = self
                .fingerprints
                .get(expected.len()..)
                .ok_or("Code Mode replay has not issued all previously acknowledged calls")?;
            self.journal = host
                .commit_code_mode_journal(CodeModeJournalBatch {
                    expected_revision: self.journal.revision(),
                    acknowledgements: vec![CodeModeAcknowledgement {
                        sequence: self.sequence,
                        issued,
                    }],
                    call_fingerprints: new_identities.to_vec(),
                    ..Default::default()
                })
                .await?;
        }
        if let Some(entry) = self.journal.entries().get(self.sequence) {
            return self.deliver(host, entry.delivery.clone()).await;
        }

        // The VM has reproduced every acknowledged drain. Earlier attempts
        // may have died at any point during admission; keys safely reattach.
        let mut registry_wait = None::<(uuid::Uuid, i64)>;
        for (id, call) in std::mem::take(&mut self.staged) {
            check_deadline(self.deadline)?;
            if let Some((foreground, timeout)) =
                foreground.filter(|_| call.name == FOREGROUND_SUBAGENT)
            {
                let request = match foreground.request(call.arguments) {
                    Ok(request) => request,
                    Err(reason) => {
                        self.rejected
                            .insert(id, CodeModeDeliveryResult::ForegroundRejected(reason));
                        continue;
                    }
                };
                let now = crate::runtime::wall_time_millis();
                if let Some(deadline) = self.journal.foreground_deadline(id) {
                    if now >= deadline || self.expired_foreground.contains(&id) {
                        self.rejected
                            .insert(id, CodeModeDeliveryResult::ForegroundTimedOut);
                        continue;
                    }
                } else {
                    let millis = i64::try_from(timeout.as_millis()).unwrap_or(i64::MAX);
                    self.journal = host
                        .commit_code_mode_journal(CodeModeJournalBatch {
                            expected_revision: self.journal.revision(),
                            foreground_deadlines: vec![(id, now.saturating_add(millis))],
                            ..Default::default()
                        })
                        .await?;
                }
                let admission = host.start_code_mode_foreground(request).await;
                match admission {
                    Ok(child) => {
                        self.active.insert(id, CodeModeChild::Foreground(child));
                    }
                    Err(reason) => {
                        self.rejected
                            .insert(id, CodeModeDeliveryResult::ForegroundRejected(reason));
                    }
                }
                continue;
            }
            let key = format!("code-mode-{id}");
            let Some(namespace) = self.namespace_for(&call.name) else {
                let inference = call.name == CODE_MODE_MODEL_OPERATION
                    && matches!(
                        call.arguments["action"].as_str(),
                        Some("classify" | "generateImages")
                    );
                if inference && self.model_inference.len() >= CODE_MODE_INFERENCE_LIMIT {
                    // Keep later discovery and resolution calls eligible while
                    // this inference waits for an earlier delivery.
                    self.staged.insert(id, call);
                    continue;
                }
                let child = host
                    .start_child_now(&key, &call.name, call.arguments)
                    .await?;
                self.active.insert(id, CodeModeChild::Task(child));
                if inference {
                    self.model_inference.insert(id);
                }
                continue;
            };
            let saved_deadline = self.journal.namespace_deadline(id);
            match host
                .start_namespaced_child_now(NamespacedChildRequest {
                    namespace,
                    name: call.name.clone(),
                    key,
                    input: call.arguments.clone(),
                    until_millis: saved_deadline,
                })
                .await?
            {
                NamespacedChild::Started { call, .. } => {
                    self.active.insert(id, CodeModeChild::Task(call));
                }
                NamespacedChild::Pending {
                    observed,
                    until_millis,
                } => {
                    if saved_deadline.is_none() {
                        self.journal = host
                            .commit_code_mode_journal(CodeModeJournalBatch {
                                expected_revision: self.journal.revision(),
                                namespace_deadlines: vec![(id, until_millis)],
                                ..Default::default()
                            })
                            .await?;
                    }
                    let earliest =
                        registry_wait.map_or(until_millis, |(_, at)| at.min(until_millis));
                    registry_wait =
                        Some((registry_wait.map_or(observed, |(epoch, _)| epoch), earliest));
                    self.staged.insert(id, call);
                }
                NamespacedChild::Unavailable { reason } => {
                    self.rejected
                        .insert(id, CodeModeDeliveryResult::NamespaceUnavailable(reason));
                }
            }
        }
        if self.active.is_empty() && registry_wait.is_none() && self.rejected.is_empty() {
            return Err("Code Mode has no pending call to settle the script".into());
        }

        let calls: Vec<_> = self.active.values().cloned().collect();
        let task_calls: Option<Vec<AsyncTaskCall>> = calls
            .iter()
            .map(|call| match call {
                CodeModeChild::Task(child) => Some(child.clone()),
                CodeModeChild::Foreground(_) => None,
            })
            .collect();
        let (ready, may_park) = if let Some(task_calls) = &task_calls {
            let (ended, may_park) = host.code_mode_child_wait_snapshot(task_calls).await?;
            let ready = ended
                .first()
                .map(|first| {
                    task_calls
                        .iter()
                        .position(|child| child.task_id() == *first)
                        .ok_or("Code Mode observed an unknown child")
                })
                .transpose()?;
            (ready, may_park)
        } else {
            host.code_mode_work_snapshot(&calls).await?
        };
        let now = crate::runtime::wall_time_millis();
        let ready = if let Some(index) = ready {
            let (&id, child) = self
                .active
                .iter()
                .nth(index)
                .ok_or("Code Mode observed an unknown child")?;
            let result = match child {
                CodeModeChild::Task(child) => CodeModeDeliveryResult::Tool(child.clone()),
                CodeModeChild::Foreground(child) => {
                    CodeModeDeliveryResult::Foreground(child.clone())
                }
            };
            Some((id, result))
        } else {
            self.active
                .keys()
                .filter_map(|&id| {
                    let at = self.journal.foreground_deadline(id)?;
                    (now >= at || self.expired_foreground.contains(&id)).then_some((at, id))
                })
                .min()
                .map(|(_, id)| (id, CodeModeDeliveryResult::ForegroundTimedOut))
                .or_else(|| self.rejected.pop_first())
        };
        if let Some((id, result)) = ready {
            check_deadline(self.deadline)?;
            let mut at = now.max(self.last_clock);
            if matches!(result, CodeModeDeliveryResult::ForegroundTimedOut) {
                let deadline = self
                    .journal
                    .foreground_deadline(id)
                    .ok_or("Code Mode timeout requires a saved deadline")?;
                at = at.max(deadline);
            }
            let delivery = CodeModeDelivery {
                call_id: id,
                at_millis: at,
                result,
            };
            self.journal = host
                .commit_code_mode_journal(CodeModeJournalBatch {
                    expected_revision: self.journal.revision(),
                    deliveries: vec![delivery.clone()],
                    ..Default::default()
                })
                .await?;
            return self.deliver(host, delivery).await;
        }
        if may_park || calls.is_empty() {
            let wait = match (task_calls, registry_wait) {
                (Some(calls), Some((observed, until_millis))) => DurableWait::CodeModeRegistry {
                    calls,
                    observed,
                    until_millis,
                },
                (Some(calls), None) => DurableWait::CodeMode(calls),
                (None, registry) => DurableWait::CodeModeWork {
                    calls,
                    submission_until_millis: self
                        .active
                        .keys()
                        .filter_map(|id| self.journal.foreground_deadline(*id))
                        .min(),
                    registry,
                },
            };
            return Ok(DispatchNext::Park(wait));
        }
        Ok(DispatchNext::Vm(CodeModeNext::Running))
    }

    async fn deliver(
        &mut self,
        host: &dyn DurableTaskHost,
        delivery: CodeModeDelivery,
    ) -> Result<DispatchNext, String> {
        let id = delivery.call_id;
        if id as usize > self.fingerprints.len() || self.delivered.contains(&id) {
            return Err("Code Mode replay has no matching pending call".into());
        }
        let outcome = match delivery.result {
            CodeModeDeliveryResult::Tool(child) => {
                let outcome = host
                    .code_mode_child_result(&format!("code-mode-{id}"), &child)
                    .await?
                    .ok_or("Code Mode delivery references an unsettled child")?;
                ordinary_child_outcome(Ok(Some(outcome)))
            }
            CodeModeDeliveryResult::Foreground(call) => host
                .code_mode_foreground_result(&call)
                .await?
                .ok_or("Code Mode delivery references an unsettled foreground submission")?,
            CodeModeDeliveryResult::ForegroundTimedOut => {
                Outcome::Unknown("foreground subagent did not settle before its deadline".into())
            }
            CodeModeDeliveryResult::NamespaceUnavailable(reason)
            | CodeModeDeliveryResult::ForegroundRejected(reason) => Outcome::Failed(reason),
            CodeModeDeliveryResult::Global { .. } => {
                return Err("Code Mode VM cannot replay this global result".into());
            }
        };
        self.sequence += 1;
        self.delivered.insert(id);
        self.staged.remove(&id);
        self.active.remove(&id);
        self.model_inference.remove(&id);
        self.last_clock = delivery.at_millis;
        Ok(DispatchNext::Vm(CodeModeNext::Deliver {
            id,
            at_millis: delivery.at_millis,
            outcome,
        }))
    }
}

fn check_deadline(deadline: Option<(i64, u64)>) -> Result<(), String> {
    if let Some((at, timeout)) = deadline
        && crate::runtime::wall_time_millis() >= at
    {
        return Err(format!(
            "Script timed out: Execution timed out after {timeout} ms"
        ));
    }
    Ok(())
}
