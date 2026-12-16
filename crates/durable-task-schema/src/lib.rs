//! Single-source persisted task declarations shared by the runtime and store.
//! Consumers provide serde, serde_json and uuid imports at the expansion site.

#[macro_export]
macro_rules! declare_signal_key {
    () => {
        /// Upstream-shaped signal kind and wait key; versions do not affect matching.
        #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
        pub struct SignalKey {
            signal: String,
            key: String,
        }
    };
}

#[macro_export]
macro_rules! declare_task_schema {
    ($signal_key:ty) => {
        fn initial_version() -> u32 {
            1
        }

        fn task_tool_is_false(value: &bool) -> bool {
            !value
        }

        /// Ownership is an immutable identity edge, not an executor lease.
        #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
        pub enum TaskOwner {
            Conversation(Uuid),
            Task(Uuid),
        }

        #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
        pub struct Checkpoint {
            pub phase: String,
            pub data: Value,
        }

        /// Conditions persisted with the task. Deadlines are absolute Unix milliseconds;
        /// `Tasks` waits for all listed tasks to reach any terminal state.
        #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
        pub enum WaitFor {
            DeadlineMillis(i64),
            Signal(String),
            /// Wait for one namespaced signal key, independent of its value version.
            TypedSignal($signal_key),
            /// Typed keys to wake on, optionally bounded by an absolute deadline.
            TypedSleep {
                until_millis: Option<i64>,
                signals: Vec<$signal_key>,
            },
            /// Wake on the first matching signal or when the absolute deadline passes.
            Sleep {
                until_millis: Option<i64>,
                signals: Vec<String>,
            },
            /// Wake when all named tasks are terminal, including unowned tasks.
            Tasks(Vec<Uuid>),
            /// Wake when any named task ends. An empty set is immediately ready.
            TasksAny(Vec<Uuid>),
            /// Wake on a terminal direct child or an absolute deadline. At the
            /// deadline, elapsed time takes precedence over child completion.
            TasksAnyUntil {
                children: Vec<Uuid>,
                until_millis: i64,
            },
            /// Wait until the scheduler publishes a registry, reopens, or reaches the deadline.
            RegistryChange {
                observed: Uuid,
                until_millis: i64,
            },
            /// Resume for a completed direct child, a registry publication,
            /// a namespace lookup deadline, or a call or script deadline.
            TasksAnyOrRegistry {
                children: Vec<Uuid>,
                observed: Uuid,
                registry_until_millis: i64,
                until_millis: Option<i64>,
            },
            /// A script can wait for both task tools and owned conversation submissions.
            /// Submission receipts remain available for replay after waking.
            CodeModeWork {
                children: Vec<Uuid>,
                submissions: Vec<$signal_key>,
                /// Earliest per-call deadline, including a nested task call.
                #[serde(default, skip_serializing_if = "Option::is_none")]
                submission_until_millis: Option<i64>,
                registry: Option<(Uuid, i64)>,
                until_millis: Option<i64>,
            },
            /// Wait for all direct children; a failure cancels the other listed subtrees.
            TasksFailFast(Vec<Uuid>),
        }

        /// Durable wake reason for a typed wait.
        #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
        pub enum TypedWake {
            Signal($signal_key),
            /// A Code Mode submission receipt stays unconsumed for replay.
            Submission($signal_key),
            /// A pending call in a mixed task and submission wait reached its deadline.
            SubmissionDeadline(i64),
            Expired,
            Time,
        }

        /// Why a parked task waiting on the registry was allowed to resume.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
        pub enum RegistryWake {
            Published,
            Deadline,
        }

        #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
        pub enum TaskState {
            Ready,
            Running,
            Waiting(WaitFor),
            Completing(Value),
            CompletingFailed(String),
            Succeeded(Value),
            Failed(String),
            Cancelled,
        }

        impl TaskState {
            // Exhaustive so adding a state requires a shared lifecycle decision.
            fn is_terminal_state(&self) -> bool {
                match self {
                    Self::Succeeded(_) | Self::Failed(_) | Self::Cancelled => true,
                    Self::Ready
                    | Self::Running
                    | Self::Waiting(_)
                    | Self::Completing(_)
                    | Self::CompletingFailed(_) => false,
                }
            }
        }

        /// Versioned execution intent established during restart recovery.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(deny_unknown_fields)]
        pub(crate) struct RestartSubjectIntent {
            pub(crate) attempt: Uuid,
            pub(crate) version: u64,
        }

        #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
        pub struct Task {
            id: Uuid,
            owner: TaskOwner,
            checkpoint: Checkpoint,
            #[serde(default = "initial_version")]
            definition_version: u32,
            #[serde(default)]
            input: Value,
            state: TaskState,
            /// Identity of the current scheduler reservation; legacy and standalone
            /// task records may have none. This is not by itself an executor lease.
            #[serde(default, skip_serializing_if = "Option::is_none")]
            attempt_id: Option<Uuid>,
            /// Presentation metadata retained atomically with a nested tool result.
            #[serde(default, skip_serializing_if = "Option::is_none")]
            nested_tool_subject: Option<Result<serde_json::Map<String, Value>, String>>,
            /// Hook-processed result retained through the nested tool's failure drain.
            #[serde(default, skip_serializing_if = "Option::is_none")]
            nested_tool_failure_result: Option<Value>,
            /// Metadata from a proven cancellation, separate from held success.
            #[serde(default, skip_serializing_if = "Option::is_none")]
            nested_cancel_subject: Option<Result<serde_json::Map<String, Value>, String>>,
            /// Last scheduler attempt whose handler returned and whose transition committed.
            /// This is storage evidence only, not proof that detached work has stopped.
            #[serde(default, skip_serializing_if = "Option::is_none")]
            retired_attempt_id: Option<Uuid>,
            /// The park reservation carried by a replay-safe nested tool after wake.
            #[serde(default, skip_serializing_if = "Option::is_none")]
            waking_park_attempt: Option<Uuid>,
            /// The reservation that committed the wait from which abort was requested.
            #[serde(default, skip_serializing_if = "Option::is_none")]
            aborted_park_attempt: Option<Uuid>,
            /// Consecutive recoveries since the last changed checkpoint.
            restarts: u32,
            restart_limit: u32,
            /// Last verified dispatch within the current restart sequence.
            #[serde(default, skip_serializing_if = "Option::is_none")]
            recovered_restart_subject_intent: Option<RestartSubjectIntent>,
            /// Argument record verified when recovering a nested tool before its first park.
            #[serde(default, skip_serializing_if = "Option::is_none")]
            recovered_initial_subject_arguments_version: Option<u64>,
            #[serde(default)]
            delivered_signal: Option<Uuid>,
            #[serde(default)]
            typed_wake: Option<TypedWake>,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            registry_wake: Option<RegistryWake>,
            /// Namespace deadline for a mixed child/registry wake. Retain it
            /// through recovery so an observed expiry survives clock rollback.
            #[serde(default, skip_serializing_if = "Option::is_none")]
            registry_wait_deadline_millis: Option<i64>,
            /// Terminal direct children observed by the most recent child wait. Kept
            /// across reservation and replay until the next progress or settlement.
            #[serde(default, skip_serializing_if = "Option::is_none")]
            ended_children: Option<Vec<Uuid>>,
            /// Children named by the wait, retained to refresh ended IDs at reservation.
            #[serde(default, skip_serializing_if = "Option::is_none")]
            wake_children: Option<Vec<Uuid>>,
            /// Deadline associated with a timed child wake. Present with an
            /// empty ended list when the deadline won, even after a recovery.
            #[serde(default, skip_serializing_if = "Option::is_none")]
            child_wait_deadline_millis: Option<i64>,
            /// Registration identity; absent on records created by the standalone API.
            #[serde(default)]
            kind: Option<String>,
            /// Only explicitly replay-safe tasks may run again after an interrupted invocation.
            #[serde(default)]
            replay_safe: bool,
            /// Durable cancellation intent; retained on terminal records.
            #[serde(default)]
            abort_requested: bool,
            /// An execution reservation still running when the first abort was marked.
            #[serde(default, skip_serializing_if = "Option::is_none")]
            aborted_execution_attempt: Option<Uuid>,
            /// Conversation-owned background tasks form an ordinary abort boundary.
            #[serde(default)]
            background: bool,
            /// Set only by the TaskTool adapter, never inferred from a task kind.
            #[serde(default, skip_serializing_if = "task_tool_is_false")]
            task_tool: bool,
            /// This adapter lets owned work finish after successful completion.
            #[serde(default, skip_serializing_if = "task_tool_is_false")]
            retain_task_children_on_success: bool,
            /// A restart-limit failure awaiting its independent, one-attempt hook.
            #[serde(default, skip_serializing_if = "task_tool_is_false")]
            restart_cleanup: bool,
            /// The abort mark was issued by restart-failure child drainage.
            #[serde(default, skip_serializing_if = "task_tool_is_false")]
            restart_internal_abort: bool,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            interrupted_dispatch_attempt: Option<Uuid>,
            /// A woken unsafe execution interrupted before its cleanup.
            #[serde(default, skip_serializing_if = "Option::is_none")]
            woken_interrupted_attempt: Option<Uuid>,
        }
    };
}
