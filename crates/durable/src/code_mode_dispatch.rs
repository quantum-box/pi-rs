//! A single VM attempt replays the journal before admitting keyed child calls.

use crate::async_task_tool::{AsyncTaskCall, DurableTaskHost, ordinary_child_outcome};
use crate::code_mode_journal::{
    CodeModeAcknowledgement, CodeModeDelivery, CodeModeDeliveryResult, CodeModeJournal,
    CodeModeJournalBatch,
};
use pi_rs_core::{CodeModeCall, CodeModeNext, CodeModeRound, CodeModeStart};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};

pub(crate) enum DispatchNext {
    Vm(CodeModeNext),
    Park(Vec<AsyncTaskCall>),
}

pub(crate) struct CodeModeDispatch {
    journal: CodeModeJournal,
    sequence: usize,
    staged: BTreeMap<u32, CodeModeCall>,
    fingerprints: Vec<String>,
    delivered: HashSet<u32>,
    active: BTreeMap<u32, AsyncTaskCall>,
    last_clock: i64,
    deadline: Option<(i64, u64)>,
    finished: bool,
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
        Ok(Self {
            journal,
            sequence: 0,
            staged: BTreeMap::new(),
            fingerprints: Vec::new(),
            delivered: HashSet::new(),
            active: BTreeMap::new(),
            last_clock: start.started_at_millis,
            deadline: start.deadline_millis()?.zip(start.timeout_millis),
            finished: false,
        })
    }

    pub(crate) async fn advance(
        &mut self,
        host: &dyn DurableTaskHost,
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
        for (id, call) in std::mem::take(&mut self.staged) {
            check_deadline(self.deadline)?;
            let child = host
                .start_child_now(&format!("code-mode-{id}"), &call.name, call.arguments)
                .await?;
            self.active.insert(id, child);
        }
        if self.active.is_empty() {
            return Err("Code Mode has no pending call to settle the script".into());
        }

        let calls: Vec<_> = self.active.values().cloned().collect();
        let (ended, all_waiting) = host.code_mode_child_wait_snapshot(&calls).await?;
        if let Some(first) = ended.first() {
            check_deadline(self.deadline)?;
            let (&id, child) = self
                .active
                .iter()
                .find(|(_, child)| child.task_id() == *first)
                .ok_or("Code Mode observed an unknown child")?;
            let delivery = CodeModeDelivery {
                call_id: id,
                at_millis: crate::runtime::wall_time_millis().max(self.last_clock),
                result: CodeModeDeliveryResult::Tool(child.clone()),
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
        if all_waiting {
            return Ok(DispatchNext::Park(calls));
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
        let CodeModeDeliveryResult::Tool(child) = delivery.result else {
            return Err("Code Mode VM cannot replay this global result".into());
        };
        let outcome = host
            .child_result(&child)
            .await?
            .ok_or("Code Mode delivery references an unsettled child")?;
        self.sequence += 1;
        self.delivered.insert(id);
        self.staged.remove(&id);
        self.active.remove(&id);
        self.last_clock = delivery.at_millis;
        Ok(DispatchNext::Vm(CodeModeNext::Deliver {
            id,
            at_millis: delivery.at_millis,
            outcome: ordinary_child_outcome(Ok(Some(outcome))),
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
