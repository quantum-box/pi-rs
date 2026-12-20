//! A single VM attempt replays the journal before admitting keyed child calls.

use crate::async_task_tool::{
    AsyncTaskCall, AsyncTaskResult, CodeModeChild, DurableTaskHost, DurableWait,
    FOREGROUND_SUBAGENT, ForegroundSubagent, NamespacedChild, NamespacedChildRequest,
    ordinary_child_outcome,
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

fn call_fingerprint(call: &CodeModeCall) -> Result<String, String> {
    let encoded = serde_json::to_vec(call).map_err(|error| error.to_string())?;
    Ok(format!("{:x}", Sha256::digest(&encoded)))
}

/// Reuse the VM's durable call identity and the exact keyed child admission.
/// The same script can also invoke an ordinary child with identical arguments.
pub(crate) fn matches_image_call(
    store: &durable_store::Store,
    journal: &CodeModeJournal,
    parent: uuid::Uuid,
    child: &crate::task::Task,
) -> bool {
    let call = CodeModeCall {
        name: CODE_MODE_MODEL_OPERATION.into(),
        arguments: child.input().clone(),
    };
    let Ok(expected) = call_fingerprint(&call) else {
        return false;
    };
    let delivered: HashSet<_> = journal
        .entries()
        .iter()
        .map(|entry| entry.delivery.call_id)
        .collect();
    journal
        .call_fingerprints()
        .iter()
        .enumerate()
        .rev()
        .any(|(index, saved)| {
            let id = index as u32 + 1;
            saved == &expected
                && !delivered.contains(&id)
                && crate::keyed_child::admitted_tool_child(
                    store,
                    parent,
                    &format!("code-mode-{id}"),
                    None,
                    &call.name,
                    &call.arguments,
                )
                .is_ok_and(|binding| binding.is_some_and(|(task, _)| task == child.id()))
        })
}

fn delivered_outcome(id: uuid::Uuid, result: AsyncTaskResult, generated_image: bool) -> Outcome {
    if generated_image
        && let AsyncTaskResult::Uncertain(
            Outcome::Structured { data, .. } | Outcome::StructuredWithDetails { data, .. },
        ) = &result
        // A journal stores a reference to the child. Reconstruct every
        // legacy error verbatim, including scripts that branch on its text.
        // These payloads alone could never fit in a legacy 64 KiB receipt.
        && data["output"].as_array().is_some_and(|blocks| {
            blocks.iter()
                .filter(|block| block["type"] == "image")
                .filter_map(|block| block["data"].as_str())
                .map(str::len)
                .sum::<usize>() > 64 * 1024
        })
    {
        // Keep these bytes in the receipt and out of the VM's error string.
        return Outcome::Unknown(format!(
            "image generation requires reconciliation for task {id}. Check the saved receipt before retrying."
        ));
    }
    ordinary_child_outcome(Ok(Some(result)))
}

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
    image_generations: HashSet<u32>,
    expired_foreground: HashSet<u32>,
    child_timeout: i64,
    expired_children: HashSet<u32>,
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
        child_timeout: std::time::Duration,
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
        let expired_children = host
            .code_mode_child_deadline_reached()
            .or_else(|| host.code_mode_submission_deadline_reached())
            .into_iter()
            .flat_map(|cutoff| journal.child_deadlines_reached(cutoff))
            .collect();
        Ok(Self {
            journal,
            sequence: 0,
            staged: BTreeMap::new(),
            fingerprints: Vec::new(),
            delivered: HashSet::new(),
            active: BTreeMap::new(),
            model_inference: HashSet::new(),
            image_generations: HashSet::new(),
            expired_foreground,
            child_timeout: i64::try_from(child_timeout.as_millis()).unwrap_or(i64::MAX),
            expired_children,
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
            let identity = call_fingerprint(&call)?;
            if expected.get(index).is_some_and(|saved| saved != &identity) {
                return Err(format!("Code Mode replay diverged at call {}", index + 1));
            }
            self.fingerprints.push(identity);
            if call.name == CODE_MODE_MODEL_OPERATION
                && call.arguments["action"] == "generateImages"
            {
                self.image_generations.insert(index as u32 + 1);
            }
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
                        match host.admitted_code_mode_foreground(&request) {
                            Ok(Some(child)) => {
                                self.active.insert(id, CodeModeChild::Foreground(child));
                            }
                            Ok(None) => {
                                self.rejected
                                    .insert(id, CodeModeDeliveryResult::ForegroundTimedOut);
                            }
                            Err(reason) => {
                                self.rejected
                                    .insert(id, CodeModeDeliveryResult::ForegroundRejected(reason));
                            }
                        }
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
            let now = crate::runtime::wall_time_millis().max(self.last_clock);
            let new_deadline = now.saturating_add(self.child_timeout);
            let model_operation = call.name == CODE_MODE_MODEL_OPERATION;
            let inference = model_operation
                && matches!(
                    call.arguments["action"].as_str(),
                    Some("classify" | "generateImages")
                );
            let namespace = self.namespace_for(&call.name);
            if let Some((child, deadline)) = host
                .admitted_code_mode_child(&key, namespace.as_deref(), &call.name, &call.arguments)
                .await?
            {
                if !model_operation {
                    self.record_child_deadline(host, id, deadline.unwrap_or(new_deadline))
                        .await?;
                }
                self.active.insert(id, CodeModeChild::Task(child));
                if inference {
                    self.model_inference.insert(id);
                }
                continue;
            }
            if self
                .journal
                .child_deadline(id)
                .is_some_and(|at| now >= at || self.expired_children.contains(&id))
            {
                self.rejected
                    .insert(id, CodeModeDeliveryResult::ChildTimedOut);
                continue;
            }
            let Some(namespace) = namespace else {
                if inference && self.model_inference.len() >= CODE_MODE_INFERENCE_LIMIT {
                    self.staged.insert(id, call);
                    continue;
                }
                // Native model globals retain the script's deadline.
                if !model_operation {
                    self.record_child_deadline(host, id, new_deadline).await?;
                }
                match host.start_child_now(&key, &call.name, call.arguments).await {
                    Ok(child) => {
                        self.active.insert(id, CodeModeChild::Task(child));
                        if inference {
                            self.model_inference.insert(id);
                        }
                    }
                    Err(reason) => {
                        self.rejected
                            .insert(id, CodeModeDeliveryResult::ChildRejected(reason));
                    }
                }
                continue;
            };
            let saved_deadline = self.journal.namespace_deadline(id);
            match host
                .start_code_mode_namespaced_child_now(
                    NamespacedChildRequest {
                        namespace: namespace.clone(),
                        name: call.name.clone(),
                        key: key.clone(),
                        input: call.arguments.clone(),
                        until_millis: saved_deadline,
                    },
                    new_deadline,
                )
                .await
            {
                Ok(NamespacedChild::Started {
                    call: admitted_call,
                    ..
                }) => {
                    let (admitted, deadline) = host
                        .admitted_code_mode_child(
                            &key,
                            Some(&namespace),
                            &call.name,
                            &call.arguments,
                        )
                        .await?
                        .ok_or("Code Mode namespace admission is missing")?;
                    if admitted.task_id() != admitted_call.task_id() {
                        return Err("Code Mode namespace child changed at admission".into());
                    }
                    self.record_child_deadline(
                        host,
                        id,
                        deadline.ok_or("Code Mode namespace admission has no deadline")?,
                    )
                    .await?;
                    self.active.insert(id, CodeModeChild::Task(admitted_call));
                }
                Ok(NamespacedChild::Pending {
                    observed,
                    until_millis,
                }) => {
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
                Ok(NamespacedChild::Unavailable { reason }) => {
                    self.rejected
                        .insert(id, CodeModeDeliveryResult::NamespaceUnavailable(reason));
                }
                Err(reason) => {
                    self.rejected
                        .insert(id, CodeModeDeliveryResult::ChildRejected(reason));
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
                    if let Some(at) = self.journal.child_deadline(id) {
                        (now.max(self.last_clock) >= at || self.expired_children.contains(&id))
                            .then_some((at, id, CodeModeDeliveryResult::ChildTimedOut))
                    } else {
                        let at = self.journal.foreground_deadline(id)?;
                        (now >= at || self.expired_foreground.contains(&id)).then_some((
                            at,
                            id,
                            CodeModeDeliveryResult::ForegroundTimedOut,
                        ))
                    }
                })
                .min_by_key(|(at, id, _)| (*at, *id))
                .map(|(_, id, result)| (id, result))
                .or_else(|| self.rejected.pop_first())
        };
        if let Some((id, result)) = ready {
            check_deadline(self.deadline)?;
            let reached_deadline = match result {
                CodeModeDeliveryResult::ChildTimedOut => self.journal.child_deadline(id),
                CodeModeDeliveryResult::ForegroundTimedOut => self.journal.foreground_deadline(id),
                _ => None,
            };
            let delivery = CodeModeDelivery {
                call_id: id,
                at_millis: now
                    .max(self.last_clock)
                    .max(reached_deadline.unwrap_or_default()),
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
                        .filter_map(|&id| {
                            self.journal
                                .foreground_deadline(id)
                                .or_else(|| self.journal.child_deadline(id))
                        })
                        .min(),
                    registry,
                },
            };
            return Ok(DispatchNext::Park(wait));
        }
        Ok(DispatchNext::Vm(CodeModeNext::Running))
    }

    async fn record_child_deadline(
        &mut self,
        host: &dyn DurableTaskHost,
        id: u32,
        deadline: i64,
    ) -> Result<(), String> {
        if self.journal.child_deadline(id).is_none() {
            self.journal = host
                .commit_code_mode_journal(CodeModeJournalBatch {
                    expected_revision: self.journal.revision(),
                    child_deadlines: vec![(id, deadline)],
                    ..Default::default()
                })
                .await?;
        }
        Ok(())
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
        let mut subject = None;
        let generated_image = self.image_generations.remove(&id);
        let outcome = match delivery.result {
            CodeModeDeliveryResult::Tool(child) => {
                let child = child.with_admission_key(format!("code-mode-{id}"));
                let outcome = host
                    .child_result(&child)
                    .await?
                    .ok_or("Code Mode delivery references an unsettled child")?;
                subject = host.child_subject(&child).await?;
                delivered_outcome(child.task_id(), outcome, generated_image)
            }
            CodeModeDeliveryResult::Foreground(call) => host
                .code_mode_foreground_result(&call)
                .await?
                .ok_or("Code Mode delivery references an unsettled foreground submission")?,
            CodeModeDeliveryResult::ForegroundTimedOut => {
                Outcome::Unknown("foreground subagent did not settle before its deadline".into())
            }
            CodeModeDeliveryResult::NamespaceUnavailable(reason)
            | CodeModeDeliveryResult::ForegroundRejected(reason)
            | CodeModeDeliveryResult::ChildRejected(reason) => Outcome::Failed(reason),
            CodeModeDeliveryResult::ChildTimedOut => ordinary_child_outcome(Ok(None)),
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
            reply: Box::new(pi_rs_core::NestedToolReply { outcome, subject }),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interrupted_generation_reports_the_child_without_echoing_the_image() {
        let id = uuid::Uuid::new_v4();
        let image = |data: &str| Outcome::Structured {
            data: serde_json::json!({"output":[{"type":"image","mimeType":"image/png","data":data}]}),
            attachments: vec![],
        };
        let legacy = image("iVBORw0KGgo=");
        let legacy_error = Outcome::Unknown(legacy.tool_content());
        assert_eq!(
            delivered_outcome(id, AsyncTaskResult::Uncertain(legacy), true),
            legacy_error
        );
        let image = image(&format!("iVBORw0KGgoA{}", "A".repeat(65_536)));
        let expected = image.tool_content();
        let Outcome::Unknown(reason) =
            delivered_outcome(id, AsyncTaskResult::Uncertain(image.clone()), true)
        else {
            panic!("an interrupted image is not a successful generation")
        };
        assert!(reason.contains("reconciliation") && reason.contains(&id.to_string()));
        assert!(!reason.contains("iVBORw0KGgo"));
        assert_eq!(
            delivered_outcome(id, AsyncTaskResult::Uncertain(image), false),
            Outcome::Unknown(expected)
        );
    }
}
