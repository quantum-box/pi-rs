//! Standalone, deterministic task transitions. The host must atomically persist
//! each transition and ensure only one executor acts on a committed task.
//! `task_store` provides durable wait evaluation; the host schedules polling
//! and executes tasks after acquiring a reservation.

pub use crate::task_scheduler as scheduler;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

durable_task_schema::declare_task_schema!(crate::task_store::SignalKey);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransitionError {
    InvalidState,
    RestartLimit,
    UnchangedCheckpoint,
    SelfOwned,
    InvalidWait,
    BackgroundChild,
}

pub(crate) fn validate_registry_wait(
    observed: Uuid,
    until_millis: i64,
) -> Result<(), TransitionError> {
    if observed.is_nil() || until_millis < 0 {
        return Err(TransitionError::InvalidWait);
    }
    Ok(())
}

impl Task {
    pub fn new(
        id: Uuid,
        owner: TaskOwner,
        checkpoint: Checkpoint,
        restart_limit: u32,
    ) -> Result<Self, TransitionError> {
        if owner == TaskOwner::Task(id) {
            return Err(TransitionError::SelfOwned);
        }
        Ok(Self {
            id,
            owner,
            checkpoint,
            definition_version: 1,
            input: Value::Null,
            state: TaskState::Ready,
            attempt_id: None,
            nested_tool_subject: None,
            nested_tool_failure_result: None,
            nested_cancel_subject: None,
            retired_attempt_id: None,
            waking_park_attempt: None,
            aborted_park_attempt: None,
            restarts: 0,
            restart_limit,
            recovered_restart_subject_intent: None,
            recovered_initial_subject_arguments_version: None,
            delivered_signal: None,
            typed_wake: None,
            registry_wake: None,
            registry_wait_deadline_millis: None,
            ended_children: None,
            wake_children: None,
            child_wait_deadline_millis: None,
            kind: None,
            replay_safe: false,
            abort_requested: false,
            aborted_execution_attempt: None,
            background: false,
            task_tool: false,
            retain_task_children_on_success: false,
            restart_cleanup: false,
            restart_internal_abort: false,
            interrupted_dispatch_attempt: None,
            woken_interrupted_attempt: None,
        })
    }

    /// Mark a conversation-owned task as background before registration.
    pub fn background(mut self) -> Result<Self, TransitionError> {
        if !matches!(self.owner, TaskOwner::Conversation(_)) {
            return Err(TransitionError::BackgroundChild);
        }
        if self.state != TaskState::Ready {
            return Err(TransitionError::InvalidState);
        }
        self.background = true;
        Ok(self)
    }

    pub fn is_background(&self) -> bool {
        self.background
    }

    pub(crate) fn into_task_tool(mut self) -> Self {
        self.task_tool = true;
        self
    }

    pub(crate) fn is_task_tool(&self) -> bool {
        self.task_tool
    }

    pub(crate) fn set_nested_tool_subject(
        &mut self,
        subject: Option<pi_rs_core::NestedToolSubject>,
    ) {
        self.nested_tool_subject = subject;
    }

    pub(crate) fn nested_tool_subject(&self) -> Option<&pi_rs_core::NestedToolSubject> {
        // An internal restart drain still settles as a restart failure.
        if self.restart_externally_aborted()
            || !matches!(self.state, TaskState::Succeeded(_) | TaskState::Failed(_))
        {
            return None;
        }
        self.nested_tool_subject.as_ref()
    }

    pub(crate) fn nested_tool_failure_result(&self) -> Option<&Value> {
        if matches!(self.state, TaskState::Failed(_)) {
            return self.nested_tool_failure_result.as_ref();
        }
        None
    }

    /// Execution-intent metadata committed with an aborted or interrupted child.
    /// Receipt-backed after metadata is exposed separately.
    pub(crate) fn nested_cutoff_subject(&self) -> Option<&pi_rs_core::NestedToolSubject> {
        if !self.restart_externally_aborted()
            || !matches!(self.state, TaskState::Cancelled | TaskState::Failed(_))
            || !matches!(self.owner, TaskOwner::Task(_))
        {
            return None;
        }
        self.nested_tool_subject.as_ref()
    }

    pub(crate) fn set_nested_cancel_subject(
        &mut self,
        subject: Option<pi_rs_core::NestedToolSubject>,
    ) {
        debug_assert!(matches!(
            self.state,
            TaskState::Cancelled | TaskState::Failed(_)
        ));
        self.nested_cancel_subject = subject;
    }

    pub(crate) fn nested_cancel_subject(&self) -> Option<&pi_rs_core::NestedToolSubject> {
        if !self.abort_requested
            || !matches!(self.state, TaskState::Cancelled | TaskState::Failed(_))
            || !matches!(self.owner, TaskOwner::Task(_))
        {
            return None;
        }
        self.nested_cancel_subject.as_ref()
    }

    pub(crate) fn retain_task_children_on_success(mut self) -> Self {
        self.retain_task_children_on_success = true;
        self
    }
    /// A timeout is a failed tool outcome even if the scheduler uses its
    /// successful-result transport to record it.
    pub(crate) fn cancel_task_children_on_completion(&mut self) {
        self.retain_task_children_on_success = false;
    }

    pub(crate) fn retains_task_children_on_success(&self) -> bool {
        self.task_tool && self.retain_task_children_on_success
    }

    /// Bind a new task to a registered implementation and its persisted replay policy.
    pub fn registered(mut self, kind: String, replay_safe: bool) -> Self {
        self.kind = Some(kind);
        self.replay_safe = replay_safe;
        self
    }

    /// Bind a newly created task to a positive definition version and input.
    pub fn registered_versioned(
        mut self,
        kind: String,
        replay_safe: bool,
        version: u32,
        input: Value,
    ) -> Result<Self, TransitionError> {
        if version == 0 || self.state != TaskState::Ready {
            return Err(TransitionError::InvalidState);
        }
        self.kind = Some(kind);
        self.replay_safe = replay_safe;
        self.definition_version = version;
        self.input = input;
        Ok(self)
    }
    pub fn definition_version(&self) -> u32 {
        self.definition_version
    }
    pub fn input(&self) -> &Value {
        &self.input
    }
    pub(crate) fn migrate(&mut self, version: u32, input: Value, checkpoint: Checkpoint) {
        self.definition_version = version;
        self.input = input;
        self.waking_park_attempt = None;
        self.aborted_park_attempt = None;
        self.recovered_restart_subject_intent = None;
        self.recovered_initial_subject_arguments_version = None;
        self.typed_wake = None;
        // Migration does not consume a child wake or unfreeze a replayed one.
        self.checkpoint = checkpoint;
    }

    pub fn kind(&self) -> Option<&str> {
        self.kind.as_deref()
    }
    pub fn replay_safe(&self) -> bool {
        self.replay_safe
    }

    pub fn abort_requested(&self) -> bool {
        self.abort_requested
    }

    /// Whether all scheduler-owned lifecycle fields are in their initial state.
    pub(crate) fn is_fresh_admission(&self) -> bool {
        self.state == TaskState::Ready
            && !self.abort_requested
            && self.aborted_execution_attempt.is_none()
            && !self.restart_cleanup
            && self.interrupted_dispatch_attempt.is_none()
            && self.woken_interrupted_attempt.is_none()
            && self.restarts == 0
            && self.recovered_restart_subject_intent.is_none()
            && self.recovered_initial_subject_arguments_version.is_none()
            && self.attempt_id.is_none()
            && self.nested_tool_subject.is_none()
            && self.nested_tool_failure_result.is_none()
            && self.nested_cancel_subject.is_none()
            && self.retired_attempt_id.is_none()
            && self.waking_park_attempt.is_none()
            && self.aborted_park_attempt.is_none()
            && self.delivered_signal.is_none()
            && self.typed_wake.is_none()
            && self.registry_wake.is_none()
            && self.registry_wait_deadline_millis.is_none()
            && self.ended_children.is_none()
            && self.wake_children.is_none()
            && self.child_wait_deadline_millis.is_none()
    }

    pub(crate) fn tracks_initial_subject_recovery(&self) -> bool {
        self.replay_safe
            && self.task_tool
            && matches!(self.owner, TaskOwner::Task(_))
            && matches!(
                self.checkpoint.phase.as_str(),
                "initial" | "replay-safe-async-prepared"
            )
    }

    pub(crate) fn recovered_initial_subject_arguments_version(&self) -> Option<u64> {
        self.recovered_initial_subject_arguments_version
    }

    pub(crate) fn record_recovered_initial_subject_arguments(&mut self, version: u64) {
        self.recovered_initial_subject_arguments_version = Some(version);
    }

    fn tracks_nested_tool_park(&self) -> bool {
        self.replay_safe
            && self.task_tool
            && matches!(self.owner, TaskOwner::Task(_))
            && self.checkpoint.phase == "replay-safe-async-wait"
    }

    pub(crate) fn request_abort(&mut self) -> Result<(), TransitionError> {
        if self.is_terminal() {
            return Err(TransitionError::InvalidState);
        }
        self.restart_internal_abort = false;
        self.recovered_restart_subject_intent = None;
        if !self.abort_requested {
            if self.tracks_nested_tool_park()
                && matches!(
                    self.state,
                    TaskState::Waiting(_) | TaskState::Ready | TaskState::Running
                )
            {
                self.aborted_park_attempt =
                    self.waking_park_attempt.take().or(self.retired_attempt_id);
            }
            if self.state == TaskState::Running
                && self.is_task_tool()
                && matches!(self.owner, TaskOwner::Task(_))
            {
                self.aborted_execution_attempt = self.attempt_id;
            }
            self.abort_requested = true;
            self.retired_attempt_id = None;
            self.restarts = 0;
        }
        self.typed_wake = None;
        self.registry_wake = None;
        self.registry_wait_deadline_millis = None;
        self.ended_children = None;
        self.wake_children = None;
        self.child_wait_deadline_millis = None;
        if matches!(self.state, TaskState::Waiting(_)) {
            self.state = TaskState::Ready;
        }
        Ok(())
    }

    pub(crate) fn matches_execution_abort(&self, mut execution: Task) -> bool {
        if execution.request_abort().is_err() {
            return false;
        }
        // Older marks lack the reservation field. The caller still checks the
        // original dispatch and its durable argument record.
        if self.aborted_execution_attempt.is_none() {
            execution.aborted_execution_attempt = None;
        }
        execution == *self
    }

    pub(crate) fn waking_park_attempt(&self) -> Option<Uuid> {
        self.waking_park_attempt
    }

    pub(crate) fn aborted_park_attempt(&self) -> Option<Uuid> {
        self.aborted_park_attempt
    }

    pub(crate) fn woken_interrupted_attempt(&self) -> Option<Uuid> {
        self.woken_interrupted_attempt
    }
    /// The caller must atomically fence the exact woken intent and park proof.
    pub(crate) fn recover_interrupted_woken_for_cleanup(&mut self) -> Result<(), TransitionError> {
        let attempt = self.attempt_id.ok_or(TransitionError::InvalidState)?;
        self.recover()?;
        self.request_abort()?;
        self.woken_interrupted_attempt = Some(attempt);
        Ok(())
    }

    pub fn id(&self) -> Uuid {
        self.id
    }
    pub fn owner(&self) -> &TaskOwner {
        &self.owner
    }
    pub fn state(&self) -> &TaskState {
        &self.state
    }
    pub fn checkpoint(&self) -> &Checkpoint {
        &self.checkpoint
    }
    pub fn restarts(&self) -> u32 {
        self.restarts
    }
    pub fn restart_limit(&self) -> u32 {
        self.restart_limit
    }

    pub(crate) fn recovered_restart_subject_intent(&self) -> Option<RestartSubjectIntent> {
        self.recovered_restart_subject_intent
    }

    pub(crate) fn set_recovered_restart_subject_intent(
        &mut self,
        intent: Option<RestartSubjectIntent>,
    ) {
        self.recovered_restart_subject_intent = intent;
    }

    /// Wake reason retained through recovery until progress, parking, or termination.
    pub fn typed_wake(&self) -> Option<&TypedWake> {
        self.typed_wake.as_ref()
    }

    pub(crate) fn set_typed_wake(&mut self, wake: TypedWake) {
        self.typed_wake = Some(wake);
    }

    pub(crate) fn code_mode_submission_woke(&self) -> bool {
        matches!(
            self.typed_wake(),
            Some(TypedWake::Submission(_) | TypedWake::SubmissionDeadline(_))
        )
    }

    /// Why the registry wait woke, retained if the resumed attempt is recovered.
    pub fn registry_wake(&self) -> Option<RegistryWake> {
        self.registry_wake
    }

    pub(crate) fn set_registry_wake(&mut self, wake: RegistryWake) {
        self.registry_wake = Some(wake);
    }

    pub(crate) fn set_registry_wait_deadline(&mut self, deadline: i64) {
        self.registry_wait_deadline_millis = Some(deadline);
    }

    pub(crate) fn registry_wait_deadline(&self) -> Option<i64> {
        self.registry_wait_deadline_millis
    }

    /// Terminal direct-child IDs frozen at reservation after a child wait.
    /// The same snapshot is retained if this invocation is replayed after a crash.
    pub fn ended_children(&self) -> Option<&[Uuid]> {
        self.ended_children.as_deref()
    }

    pub(crate) fn set_child_wake(&mut self, on: Vec<Uuid>, ended: Vec<Uuid>) {
        self.wake_children = Some(on);
        self.ended_children = Some(ended);
    }

    /// A registry or submission wake can occur with zero ended children. Keep
    /// that distinct from an empty snapshot recording a script timeout.
    pub(crate) fn set_mixed_child_wake(&mut self, on: Vec<Uuid>, ended: Vec<Uuid>) {
        self.wake_children = Some(on);
        self.ended_children = (!ended.is_empty()).then_some(ended);
    }

    pub(crate) fn set_child_wait_deadline(&mut self, until_millis: i64) {
        self.child_wait_deadline_millis = Some(until_millis);
    }

    pub(crate) fn child_wait_deadline(&self) -> Option<i64> {
        self.child_wait_deadline_millis
    }

    /// Whether a timed child wait reached its deadline without delivering a child.
    pub fn child_wait_timed_out(&self) -> bool {
        self.child_wait_deadline_millis.is_some()
            && self.ended_children.as_ref().is_some_and(Vec::is_empty)
    }

    pub(crate) fn wake_children(&self) -> Option<&[Uuid]> {
        self.wake_children.as_deref()
    }

    pub(crate) fn refresh_ended_children(&mut self, ended: Vec<Uuid>) {
        self.ended_children = Some(ended);
        // The first reservation freezes the wake for deterministic replay.
        self.wake_children = None;
    }

    pub(crate) fn refresh_mixed_child_wake(&mut self, ended: Vec<Uuid>) {
        self.ended_children = (!ended.is_empty()).then_some(ended);
        self.wake_children = None;
    }

    pub fn delivered_signal(&self) -> Option<Uuid> {
        self.delivered_signal
    }

    /// Reserve only ready work. Recovery at the limit stays ready but cannot run.
    pub fn start(&mut self) -> Result<(), TransitionError> {
        if self.state != TaskState::Ready {
            return Err(TransitionError::InvalidState);
        }
        if self.restarts > 0 && self.restarts >= self.restart_limit {
            return Err(TransitionError::RestartLimit);
        }
        // A wake can be aborted before its own arguments are recorded. Carry
        // the park reservation across start and recovery of this checkpoint.
        if !self.abort_requested && self.tracks_nested_tool_park() {
            self.waking_park_attempt = self.waking_park_attempt.or(self.retired_attempt_id);
        }
        self.state = TaskState::Running;
        self.attempt_id = None;
        self.retired_attempt_id = None;
        Ok(())
    }

    pub(crate) fn start_attempt(&mut self, attempt_id: Uuid) -> Result<(), TransitionError> {
        self.start()?;
        self.attempt_id = Some(attempt_id);
        Ok(())
    }

    pub(crate) fn attempt_id(&self) -> Option<Uuid> {
        self.attempt_id
    }

    /// A completed reservation is valid only together with the task's storage
    /// version and external executor/abort fences; it does not prove a join.
    pub(crate) fn retired_attempt_id(&self) -> Option<Uuid> {
        self.retired_attempt_id
    }

    /// Called only after the handler returned and its proposed transition has
    /// been applied to a clone. Persist it in the same CAS as that transition.
    pub(crate) fn record_completed_attempt(
        &mut self,
        running: &Task,
    ) -> Result<(), TransitionError> {
        if self.id != running.id
            || running.state != TaskState::Running
            || self.state == TaskState::Running
            || self.attempt_id.is_some()
            || self.abort_requested
            || running.abort_requested
        {
            return Err(TransitionError::InvalidState);
        }
        self.retired_attempt_id = Some(running.attempt_id.ok_or(TransitionError::InvalidState)?);
        Ok(())
    }

    /// Explicitly recover a persisted running task after the host establishes
    /// that its prior executor is gone. No effects are replayed by this method.
    pub fn recover(&mut self) -> Result<(), TransitionError> {
        self.yield_ready()?;
        self.restarts = self.restarts.saturating_add(1);
        self.retired_attempt_id = None;
        Ok(())
    }

    pub(crate) fn yield_ready(&mut self) -> Result<(), TransitionError> {
        self.require_running()?;
        self.state = TaskState::Ready;
        self.attempt_id = None;
        self.aborted_execution_attempt = None;
        Ok(())
    }

    /// The joined woken invocation stopped after an abort was recorded. The
    /// caller must fence its original wake intent and absence of outcomes.
    pub(crate) fn yield_aborted_woken_for_cleanup(&mut self) -> Result<(), TransitionError> {
        if !self.abort_requested {
            return Err(TransitionError::InvalidState);
        }
        let attempt = self.attempt_id.ok_or(TransitionError::InvalidState)?;
        self.yield_ready()?;
        self.woken_interrupted_attempt = Some(attempt);
        Ok(())
    }

    /// A changed checkpoint is durable progress and resets the restart count.
    pub fn advance(&mut self, checkpoint: Checkpoint) -> Result<(), TransitionError> {
        self.require_running()?;
        if self.checkpoint == checkpoint {
            return Err(TransitionError::UnchangedCheckpoint);
        }
        self.checkpoint = checkpoint;
        self.waking_park_attempt = None;
        self.aborted_park_attempt = None;
        self.restarts = 0;
        self.recovered_restart_subject_intent = None;
        self.recovered_initial_subject_arguments_version = None;
        self.typed_wake = None;
        self.registry_wake = None;
        self.registry_wait_deadline_millis = None;
        self.ended_children = None;
        self.wake_children = None;
        self.child_wait_deadline_millis = None;
        Ok(())
    }

    /// A non-abort transition from running to waiting is durable progress once
    /// committed; retries begin a fresh budget after that commit.
    pub fn wait(&mut self, condition: WaitFor) -> Result<(), TransitionError> {
        self.require_running()?;
        if let WaitFor::Sleep {
            until_millis,
            signals,
        } = &condition
            && ((until_millis.is_none() && signals.is_empty())
                || until_millis.is_some_and(|time| time < 0)
                || signals.iter().any(String::is_empty))
        {
            return Err(TransitionError::InvalidWait);
        }
        if let WaitFor::TasksAnyUntil { until_millis, .. } = &condition
            && *until_millis < 0
        {
            return Err(TransitionError::InvalidWait);
        }
        if let WaitFor::RegistryChange {
            observed,
            until_millis,
        } = &condition
        {
            validate_registry_wait(*observed, *until_millis)?;
        }
        if let WaitFor::TasksAnyOrRegistry {
            observed,
            registry_until_millis,
            until_millis,
            ..
        } = &condition
            && (observed.is_nil()
                || *registry_until_millis < 0
                || until_millis.is_some_and(|time| time < 0))
        {
            return Err(TransitionError::InvalidWait);
        }
        if let WaitFor::CodeModeWork {
            children,
            submissions,
            submission_until_millis,
            registry,
            until_millis,
        } = &condition
            && (submissions.is_empty()
                || children.len().saturating_add(submissions.len()) > 256
                || until_millis.is_some_and(|at| at < 0)
                || registry.is_some_and(|(epoch, at)| epoch.is_nil() || at < 0)
                || submission_until_millis.is_some_and(|at| at < 0)
                || !crate::task_store::valid_submission_wait_keys(submissions))
        {
            return Err(TransitionError::InvalidWait);
        }
        if let WaitFor::TypedSleep {
            until_millis,
            signals,
        } = &condition
            && ((until_millis.is_none() && signals.is_empty())
                || until_millis.is_some_and(|time| time < 0)
                || signals
                    .iter()
                    .enumerate()
                    .any(|(i, key)| signals[..i].contains(key)))
        {
            return Err(TransitionError::InvalidWait);
        }
        self.delivered_signal = None;
        self.typed_wake = None;
        self.registry_wake = None;
        self.registry_wait_deadline_millis = None;
        self.ended_children = None;
        self.wake_children = None;
        self.child_wait_deadline_millis = None;
        if !self.abort_requested {
            self.restarts = 0;
        }
        self.state = TaskState::Waiting(condition);
        self.attempt_id = None;
        self.aborted_execution_attempt = None;
        self.waking_park_attempt = None;
        self.aborted_park_attempt = None;
        self.recovered_restart_subject_intent = None;
        self.recovered_initial_subject_arguments_version = None;
        Ok(())
    }

    /// The host is responsible for establishing that the wait was satisfied.
    pub fn wake(&mut self) -> Result<(), TransitionError> {
        if !matches!(self.state, TaskState::Waiting(_)) {
            return Err(TransitionError::InvalidState);
        }
        self.state = TaskState::Ready;
        Ok(())
    }

    pub(crate) fn wake_with_signal(&mut self, id: Uuid) -> Result<(), TransitionError> {
        self.wake()?;
        self.delivered_signal = Some(id);
        Ok(())
    }

    pub fn succeed(&mut self, result: Value) -> Result<(), TransitionError> {
        self.require_running()?;
        self.state = TaskState::Succeeded(result);
        self.attempt_id = None;
        self.aborted_execution_attempt = None;
        self.waking_park_attempt = None;
        self.aborted_park_attempt = None;
        self.recovered_restart_subject_intent = None;
        self.recovered_initial_subject_arguments_version = None;
        self.typed_wake = None;
        self.registry_wake = None;
        self.registry_wait_deadline_millis = None;
        self.ended_children = None;
        self.wake_children = None;
        self.child_wait_deadline_millis = None;
        Ok(())
    }

    pub(crate) fn hold_success(&mut self, result: Value) -> Result<(), TransitionError> {
        self.succeed(result)?;
        self.state = match std::mem::replace(&mut self.state, TaskState::Ready) {
            TaskState::Succeeded(value) => TaskState::Completing(value),
            _ => unreachable!(),
        };
        Ok(())
    }

    /// Turn a prepared successful candidate into a held outcome after a
    /// fenced rescan discovers newly admitted owned work.
    pub(crate) fn hold_prepared_success(&mut self) -> Result<(), TransitionError> {
        let TaskState::Succeeded(value) = &self.state else {
            return Err(TransitionError::InvalidState);
        };
        self.state = TaskState::Completing(value.clone());
        Ok(())
    }

    pub fn is_completing(&self) -> bool {
        matches!(
            self.state,
            TaskState::Completing(_) | TaskState::CompletingFailed(_)
        )
    }

    pub(crate) fn interrupted_dispatch_attempt(&self) -> Option<Uuid> {
        self.interrupted_dispatch_attempt
    }
    pub(crate) fn holds_interrupted_cleanup(&self) -> bool {
        self.interrupted_dispatch_attempt.is_some()
    }
    pub(crate) fn hold_interrupted_failure(&mut self) -> Result<(), TransitionError> {
        let attempt = self.attempt_id.ok_or(TransitionError::InvalidState)?;
        self.hold_failure("interrupted: execution outcome requires reconciliation".into())?;
        self.interrupted_dispatch_attempt = Some(attempt);
        self.restarts = 0;
        Ok(())
    }
    pub(crate) fn start_interrupted_cleanup(
        &mut self,
        attempt: Uuid,
    ) -> Result<(), TransitionError> {
        if !self.holds_interrupted_cleanup()
            || self.abort_requested
            || self.attempt_id.is_some()
            || !matches!(&self.state,TaskState::CompletingFailed(reason) if reason=="interrupted: execution outcome requires reconciliation")
        {
            return Err(TransitionError::InvalidState);
        }
        self.attempt_id = Some(attempt);
        self.retired_attempt_id = None;
        Ok(())
    }
    pub(crate) fn defer_interrupted_cleanup(&mut self) -> Result<(), TransitionError> {
        if !self.holds_interrupted_cleanup()
            || self.abort_requested
            || self.attempt_id.is_none()
            || !matches!(self.state, TaskState::CompletingFailed(_))
        {
            return Err(TransitionError::InvalidState);
        }
        self.attempt_id = None;
        self.retired_attempt_id = None;
        Ok(())
    }
    pub(crate) fn finish_interrupted_cleanup(&mut self) -> Result<(), TransitionError> {
        if !self.holds_interrupted_cleanup()
            || !matches!(self.state, TaskState::CompletingFailed(_))
        {
            return Err(TransitionError::InvalidState);
        }
        self.state =
            TaskState::Failed("interrupted: execution outcome requires reconciliation".into());
        self.attempt_id = None;
        self.retired_attempt_id = None;
        Ok(())
    }
    pub(crate) fn cancel_interrupted_cleanup(&mut self) -> Result<(), TransitionError> {
        if !self.holds_interrupted_cleanup()
            || !self.abort_requested
            || !matches!(self.state, TaskState::CompletingFailed(_))
        {
            return Err(TransitionError::InvalidState);
        }
        self.state = TaskState::Cancelled;
        self.attempt_id = None;
        self.retired_attempt_id = None;
        Ok(())
    }
    pub(crate) fn finish_interrupted_known(&mut self) -> Result<(), TransitionError> {
        if !self.holds_interrupted_cleanup()
            || !matches!(self.state, TaskState::CompletingFailed(_))
        {
            return Err(TransitionError::InvalidState);
        }
        self.state = TaskState::Failed("sealed outcome requires reconciliation".into());
        self.attempt_id = None;
        self.retired_attempt_id = None;
        Ok(())
    }
    pub(crate) fn holds_restart_cleanup(&self) -> bool {
        self.restart_cleanup
    }
    pub(crate) fn restart_internal_abort(&self) -> bool {
        self.restart_cleanup && self.restart_internal_abort
    }
    pub(crate) fn restart_externally_aborted(&self) -> bool {
        self.abort_requested && !self.restart_internal_abort
    }
    pub(crate) fn is_final_abort_attempt(&self) -> bool {
        self.restart_externally_aborted() && self.restarts.saturating_add(1) >= self.restart_limit
    }
    pub(crate) fn request_restart_internal_abort(&mut self) -> Result<(), TransitionError> {
        if self.abort_requested {
            return Ok(());
        }
        let recovered_intent = self.recovered_restart_subject_intent;
        self.request_abort()?;
        self.recovered_restart_subject_intent = recovered_intent;
        self.restart_internal_abort = true;
        Ok(())
    }
    pub(crate) fn hold_restart_failure(&mut self) -> Result<(), TransitionError> {
        self.hold_failure("restart limit".into())?;
        self.restart_cleanup = true;
        self.restarts = 0;
        Ok(())
    }
    pub(crate) fn start_restart_cleanup(&mut self, attempt: Uuid) -> Result<(), TransitionError> {
        if !self.restart_cleanup
            || self.restart_externally_aborted()
            || !matches!(&self.state, TaskState::CompletingFailed(reason) if reason == "restart limit")
        {
            return Err(TransitionError::InvalidState);
        }
        if self.attempt_id.is_some() {
            return Err(TransitionError::InvalidState);
        }
        self.attempt_id = Some(attempt);
        self.retired_attempt_id = None;
        self.restarts = 0;
        Ok(())
    }
    pub(crate) fn finish_restart_cleanup(&mut self) -> Result<(), TransitionError> {
        if !self.restart_cleanup
            || !matches!(
                self.state,
                TaskState::Ready | TaskState::Running | TaskState::CompletingFailed(_)
            )
        {
            return Err(TransitionError::InvalidState);
        }
        self.state = TaskState::Failed("restart limit".into());
        self.attempt_id = None;
        self.recovered_restart_subject_intent = None;
        self.retired_attempt_id = None;
        self.typed_wake = None;
        self.registry_wake = None;
        self.registry_wait_deadline_millis = None;
        self.ended_children = None;
        self.wake_children = None;
        self.child_wait_deadline_millis = None;
        Ok(())
    }
    pub(crate) fn hold_failure(&mut self, reason: String) -> Result<(), TransitionError> {
        self.fail(reason)?;
        self.state = match std::mem::replace(&mut self.state, TaskState::Ready) {
            TaskState::Failed(reason) => TaskState::CompletingFailed(reason),
            _ => unreachable!(),
        };
        Ok(())
    }

    pub(crate) fn hold_nested_tool_failure(
        &mut self,
        reason: String,
        result: Value,
    ) -> Result<(), TransitionError> {
        if !self.task_tool || !self.replay_safe || !matches!(self.owner, TaskOwner::Task(_)) {
            return Err(TransitionError::InvalidState);
        }
        self.hold_failure(reason)?;
        self.nested_tool_failure_result = Some(result);
        Ok(())
    }

    pub(crate) fn recover_held_nested_tool_failure(
        &mut self,
        reason: String,
    ) -> Result<(), TransitionError> {
        let TaskState::Completing(result) = &mut self.state else {
            return Err(TransitionError::InvalidState);
        };
        self.nested_tool_failure_result = Some(std::mem::take(result));
        self.state = TaskState::CompletingFailed(reason);
        Ok(())
    }

    pub(crate) fn finalize(&mut self) -> Result<(), TransitionError> {
        self.state = match &self.state {
            TaskState::Completing(value) => TaskState::Succeeded(value.clone()),
            TaskState::CompletingFailed(reason) => TaskState::Failed(reason.clone()),
            _ => return Err(TransitionError::InvalidState),
        };
        Ok(())
    }

    pub(crate) fn finalize_with_unsafe_reconciliation(
        &mut self,
        child: Uuid,
    ) -> Result<(), TransitionError> {
        if !matches!(self.state, TaskState::Completing(_)) {
            return Err(TransitionError::InvalidState);
        }
        self.nested_tool_subject = None;
        self.state = TaskState::Failed(format!(
            "unsafe descendant {child} requires reconciliation; held success was not published"
        ));
        Ok(())
    }

    pub fn fail(&mut self, reason: String) -> Result<(), TransitionError> {
        self.require_running()?;
        self.nested_tool_subject = None;
        self.nested_tool_failure_result = None;
        self.state = TaskState::Failed(reason);
        self.attempt_id = None;
        self.aborted_execution_attempt = None;
        self.waking_park_attempt = None;
        self.aborted_park_attempt = None;
        self.recovered_restart_subject_intent = None;
        self.recovered_initial_subject_arguments_version = None;
        self.typed_wake = None;
        self.registry_wake = None;
        self.registry_wait_deadline_millis = None;
        self.ended_children = None;
        self.wake_children = None;
        self.child_wait_deadline_millis = None;
        Ok(())
    }

    pub(crate) fn fail_abort_restart(&mut self) -> Result<(), TransitionError> {
        if self.state != TaskState::Ready || !self.abort_requested {
            return Err(TransitionError::InvalidState);
        }
        self.state = TaskState::Failed("abort restart limit".into());
        self.recovered_initial_subject_arguments_version = None;
        self.waking_park_attempt = None;
        self.aborted_park_attempt = None;
        self.typed_wake = None;
        self.registry_wake = None;
        self.registry_wait_deadline_millis = None;
        self.ended_children = None;
        self.wake_children = None;
        self.child_wait_deadline_millis = None;
        Ok(())
    }

    pub(crate) fn fail_interrupted_woken_ready(&mut self) -> Result<(), TransitionError> {
        if self.state != TaskState::Ready
            || !self.abort_requested
            || self.woken_interrupted_attempt.is_none()
        {
            return Err(TransitionError::InvalidState);
        }
        self.state =
            TaskState::Failed("interrupted woken execution; reconciliation required".into());
        Ok(())
    }

    /// Cancellation is permitted for any nonterminal state, including blocked work.
    pub fn cancel(&mut self) -> Result<(), TransitionError> {
        if matches!(
            self.state,
            TaskState::Completing(_)
                | TaskState::CompletingFailed(_)
                | TaskState::Succeeded(_)
                | TaskState::Failed(_)
                | TaskState::Cancelled
        ) {
            return Err(TransitionError::InvalidState);
        }
        self.state = TaskState::Cancelled;
        self.attempt_id = None;
        self.retired_attempt_id = None;
        self.aborted_execution_attempt = None;
        self.waking_park_attempt = None;
        self.aborted_park_attempt = None;
        self.recovered_restart_subject_intent = None;
        self.recovered_initial_subject_arguments_version = None;
        self.typed_wake = None;
        self.registry_wake = None;
        self.registry_wait_deadline_millis = None;
        self.ended_children = None;
        self.wake_children = None;
        self.child_wait_deadline_millis = None;
        Ok(())
    }

    /// Terminal children satisfy a task wait regardless of their outcome.
    pub fn is_terminal(&self) -> bool {
        self.state.is_terminal_state()
    }

    fn require_running(&self) -> Result<(), TransitionError> {
        if self.state == TaskState::Running {
            Ok(())
        } else {
            Err(TransitionError::InvalidState)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn task(limit: u32) -> Task {
        Task::new(
            Uuid::from_u128(1),
            TaskOwner::Conversation(Uuid::from_u128(2)),
            checkpoint("first", 0),
            limit,
        )
        .unwrap()
    }
    fn checkpoint(phase: &str, data: u32) -> Checkpoint {
        Checkpoint {
            phase: phase.into(),
            data: json!(data),
        }
    }

    #[test]
    fn restart_cleanup_reservation_preserves_failure_and_attempt_identity() {
        let mut task = task(3);
        task.start_attempt(Uuid::new_v4()).unwrap();
        task.hold_restart_failure().unwrap();
        assert!(
            matches!(task.state(),TaskState::CompletingFailed(reason) if reason=="restart limit")
        );
        assert!(task.holds_restart_cleanup());
        let attempt = Uuid::new_v4();
        task.start_restart_cleanup(attempt).unwrap();
        assert_eq!(task.attempt_id(), Some(attempt));
        assert!(matches!(task.state(), TaskState::CompletingFailed(_)));
        assert!(task.start_restart_cleanup(Uuid::new_v4()).is_err());
        task.finish_restart_cleanup().unwrap();
        assert_eq!(task.state(), &TaskState::Failed("restart limit".into()));
    }
    #[test]
    fn held_invalid_park_recovers_the_saved_hook_result_as_a_failure() {
        let reason = "Tool returned an invalid park: invalid wait size";
        let checkpoint = Checkpoint {
            phase: "replay-safe-async-after".into(),
            data: json!({
                "version": 1,
                "arguments": {},
                "outcome": pi_rs_core::Outcome::Failed(reason.into()),
                "host_error": "invalid_park",
                "invalid_execution_park": true,
            }),
        };
        let mut task = Task::new(
            Uuid::new_v4(),
            TaskOwner::Task(Uuid::new_v4()),
            checkpoint,
            3,
        )
        .unwrap()
        .registered("fixture".into(), true)
        .into_task_tool();
        task.start_attempt(Uuid::new_v4()).unwrap();
        let running = task.clone();
        let result = serde_json::to_value(crate::async_task_tool::DurableTaskResult::Rich {
            task_content_v1: crate::extension::ToolBlockResult {
                output: vec![json!({"type": "text", "text": "afterTool result"})],
                diagnostics: vec![crate::runtime::ToolDiagnostic {
                    severity: crate::runtime::DiagnosticSeverity::Error,
                    code: Some("invalid_park".into()),
                    message: reason.into(),
                }],
                extra: [("isError".into(), json!(true))].into_iter().collect(),
            },
        })
        .unwrap();
        task.hold_success(result.clone()).unwrap();
        task.record_completed_attempt(&running).unwrap();
        let stored = serde_json::to_value(task).unwrap();
        assert!(stored.get("nested_tool_failure_result").is_none());
        let mut task: Task = serde_json::from_value(stored).unwrap();
        let recovered = crate::async_task_tool::held_invalid_park_failure_reason(&task).unwrap();
        assert_eq!(recovered, reason);
        task.recover_held_nested_tool_failure(recovered).unwrap();
        assert!(task.nested_tool_failure_result().is_none());
        task.request_abort().unwrap();
        task.finalize().unwrap();
        assert_eq!(task.state(), &TaskState::Failed(reason.into()));
        assert_eq!(task.nested_tool_failure_result(), Some(&result));
    }

    #[test]
    fn fresh_admission_requires_all_initial_lifecycle_fields() {
        let base = task(3)
            .registered_versioned("job".into(), false, 7, json!({"x":1}))
            .unwrap();
        assert!(base.is_fresh_admission());
        let mut cases = Vec::new();
        let mut t = base.clone();
        t.attempt_id = Some(Uuid::new_v4());
        cases.push(t);
        let mut t = base.clone();
        t.retired_attempt_id = Some(Uuid::new_v4());
        cases.push(t);
        let mut t = base.clone();
        t.restarts = 1;
        cases.push(t);
        let mut t = base.clone();
        t.delivered_signal = Some(Uuid::new_v4());
        cases.push(t);
        let mut t = base.clone();
        t.typed_wake = Some(TypedWake::Time);
        cases.push(t);
        let mut t = base.clone();
        t.ended_children = Some(vec![]);
        cases.push(t);
        let mut t = base.clone();
        t.wake_children = Some(vec![]);
        cases.push(t);
        let mut t = base.clone();
        t.abort_requested = true;
        cases.push(t);
        let mut t = base.clone();
        t.restart_cleanup = true;
        cases.push(t);
        let mut t = base.clone();
        t.state = TaskState::Running;
        cases.push(t);
        assert!(cases.iter().all(|t| !t.is_fresh_admission()));
        assert!(base.clone().background().unwrap().is_fresh_admission());
    }

    #[test]
    fn roundtrip_recovery_preserves_checkpoint_owner_and_enforces_limit() {
        let mut t = task(2);
        t.start().unwrap();
        let mut t: Task = serde_json::from_str(&serde_json::to_string(&t).unwrap()).unwrap();
        assert_eq!(t.start(), Err(TransitionError::InvalidState));
        t.recover().unwrap();
        assert_eq!(t.checkpoint(), &checkpoint("first", 0));
        assert_eq!(t.owner(), &TaskOwner::Conversation(Uuid::from_u128(2)));
        t.start().unwrap();
        t.recover().unwrap();
        let before = t.clone();
        assert_eq!(t.start(), Err(TransitionError::RestartLimit));
        assert_eq!(t, before);

        t.cancel().unwrap();
    }

    #[test]
    fn generic_task_recovery_counts_running_reservation_caught_by_abort() {
        let mut task = task(1);
        task.start_attempt(Uuid::new_v4()).unwrap();
        task.request_abort().unwrap();

        let mut task: Task = serde_json::from_value(serde_json::to_value(task).unwrap()).unwrap();
        task.recover().unwrap();
        assert_eq!(task.restarts(), 1);
        assert_eq!(
            task.start_attempt(Uuid::new_v4()),
            Err(TransitionError::RestartLimit)
        );
    }

    #[test]
    fn progress_resets_restarts_but_unchanged_checkpoint_does_not() {
        let mut t = task(2);
        t.start().unwrap();
        t.recover().unwrap();
        t.start().unwrap();
        assert_eq!(
            t.advance(checkpoint("first", 0)),
            Err(TransitionError::UnchangedCheckpoint)
        );
        assert_eq!(t.restarts(), 1);
        t.advance(checkpoint("second", 1)).unwrap();
        assert_eq!(t.restarts(), 0);
        t.recover().unwrap();
        t.start().unwrap();
    }

    #[test]
    fn waiting_and_terminal_states_cannot_execute() {
        let mut t = task(3);
        t.start().unwrap();
        t.wait(WaitFor::Signal("approval".into())).unwrap();
        let before = t.clone();
        assert_eq!(t.start(), Err(TransitionError::InvalidState));
        assert_eq!(t.recover(), Err(TransitionError::InvalidState));
        assert_eq!(t.succeed(json!(1)), Err(TransitionError::InvalidState));
        assert_eq!(t, before);
        t.wake().unwrap();
        t.start().unwrap();
        t.succeed(json!({"ok": true})).unwrap();
        let before = t.clone();
        assert_eq!(t.start(), Err(TransitionError::InvalidState));
        assert_eq!(t.wake(), Err(TransitionError::InvalidState));
        assert_eq!(t.cancel(), Err(TransitionError::InvalidState));
        assert_eq!(t, before);
    }

    #[test]
    fn abort_remembers_the_park_attempt_before_the_next_reservation() {
        let dispatch = Uuid::new_v4();
        for (phase, woke, expected) in [
            ("replay-safe-async-wait", false, Some(dispatch)),
            ("replay-safe-async-wait", true, Some(dispatch)),
            ("replay-safe-async-hook-gate", false, None),
            ("replay-safe-async-hook-gate", true, None),
        ] {
            let mut running = Task::new(
                Uuid::new_v4(),
                TaskOwner::Task(Uuid::new_v4()),
                checkpoint("initial", 0),
                3,
            )
            .unwrap()
            .registered_versioned("nested".into(), true, 1, json!({}))
            .unwrap()
            .into_task_tool();
            running.start_attempt(dispatch).unwrap();
            let mut parked = running.clone();
            parked.advance(checkpoint(phase, 1)).unwrap();
            parked.wait(WaitFor::Signal("wake".into())).unwrap();
            parked.record_completed_attempt(&running).unwrap();
            if woke {
                parked.wake().unwrap();
            }

            parked.request_abort().unwrap();
            assert_eq!(parked.aborted_park_attempt(), expected);
            parked.start_attempt(Uuid::new_v4()).unwrap();
            parked.recover().unwrap();
            parked.request_abort().unwrap();
            assert_eq!(parked.aborted_park_attempt(), expected);
        }
    }

    #[test]
    fn valid_wait_resets_restarts_but_rejected_wait_does_not() {
        let waits = [
            WaitFor::Signal("approval".into()),
            WaitFor::Sleep {
                until_millis: Some(1),
                signals: vec![],
            },
            WaitFor::TypedSleep {
                until_millis: Some(1),
                signals: vec![],
            },
            WaitFor::Tasks(vec![Uuid::new_v4()]),
            WaitFor::TasksAny(vec![Uuid::new_v4()]),
            WaitFor::TasksFailFast(vec![Uuid::new_v4()]),
        ];
        for wait in waits {
            let mut t = task(3);
            t.start().unwrap();
            t.recover().unwrap();
            t.start().unwrap();
            assert_eq!(t.restarts(), 1);
            t.wait(wait).unwrap();
            assert_eq!(t.restarts(), 0);
            t.wake().unwrap();
            t.start().unwrap();
            t.recover().unwrap();
            assert_eq!(t.restarts(), 1);
        }
        let mut t = task(3);
        t.start().unwrap();
        t.recover().unwrap();
        t.start().unwrap();
        let before = t.clone();
        assert_eq!(
            t.wait(WaitFor::Sleep {
                until_millis: None,
                signals: vec![]
            }),
            Err(TransitionError::InvalidWait)
        );
        assert_eq!(t, before);
        let mut aborting = task(3);
        aborting.start().unwrap();
        aborting.request_abort().unwrap();
        aborting.recover().unwrap();
        aborting.start().unwrap();
        aborting.wait(WaitFor::Signal("go".into())).unwrap();
        assert_eq!(aborting.restarts(), 1, "cleanup budget must not be reset");
    }

    #[test]
    fn wait_restart_reset_is_atomic_with_store_commit() {
        use crate::task_store::{Save, TaskStore};
        let dir = tempfile::tempdir().unwrap();
        let store = durable_store::Store::open(dir.path().join("db")).unwrap();
        let tasks = TaskStore::new(&store);
        let t = task(3);
        tasks.save(&[Save::Create(&t)]).unwrap();
        let current = tasks.load(t.id()).unwrap().unwrap();
        tasks.update(&current, |task| task.start()).unwrap();
        let current = tasks.load(t.id()).unwrap().unwrap();
        tasks.update(&current, |task| task.recover()).unwrap();
        let current = tasks.load(t.id()).unwrap().unwrap();
        tasks.update(&current, |task| task.start()).unwrap();
        let current = tasks.load(t.id()).unwrap().unwrap();
        assert_eq!(current.task.restarts(), 1);
        let mut next = current.clone();
        next.task.wait(WaitFor::Signal("go".into())).unwrap();
        let batch = tasks.prepare_save(&[Save::Update(&next)]).unwrap();
        tasks.update(&current, |_| Ok(())).unwrap();
        assert!(matches!(
            store.commit(&batch.checks, &batch.mutations),
            Err(durable_store::Error::Conflict { .. })
        ));
        let current = tasks.load(t.id()).unwrap().unwrap();
        assert_eq!(current.task.restarts(), 1);
        assert_eq!(current.task.state(), &TaskState::Running);
        let mut next = current.clone();
        next.task.wait(WaitFor::Signal("go".into())).unwrap();
        let batch = tasks.prepare_save(&[Save::Update(&next)]).unwrap();
        store.commit(&batch.checks, &batch.mutations).unwrap();
        let committed = tasks.load(t.id()).unwrap().unwrap().task;
        assert_eq!(committed.restarts(), 0);
        assert_eq!(
            committed.state(),
            &TaskState::Waiting(WaitFor::Signal("go".into()))
        );
    }

    #[test]
    fn ownership_and_failure_are_explicit() {
        assert_eq!(
            Task::new(
                Uuid::from_u128(1),
                TaskOwner::Task(Uuid::from_u128(1)),
                checkpoint("x", 0),
                1
            ),
            Err(TransitionError::SelfOwned)
        );
        let mut t = Task::new(
            Uuid::from_u128(1),
            TaskOwner::Task(Uuid::from_u128(2)),
            checkpoint("x", 0),
            0,
        )
        .unwrap();
        t.start().unwrap(); // Zero permits the initial invocation, but no restart.
        t.fail("failed".into()).unwrap();
        assert_eq!(t.start(), Err(TransitionError::InvalidState));
        assert_eq!(t.recover(), Err(TransitionError::InvalidState));
    }
}
