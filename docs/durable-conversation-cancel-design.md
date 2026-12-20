# Conversation-owned external cancellation: integration notes

## Nested and woken cancellation groundwork

Upstream `main` at `8209929fb553e7a8c91dc0894569f9ec43dd201f`
uses the same ToolTask cancellation path for nested calls and for a woken
execution interrupted after intent. It passes the last parked checkpoint and
prepared arguments, disallows nested work from `cancel`, and runs abort or
interruption after hooks where applicable. The cancellation path is unchanged
from the local `9cd49d2c00ac446f774b878d25923bdb3739dadd` reference; later
changes in `packages/durable` include changes to park and slot representations.

Explicitly registered at-most-once park cancellation applies to a conversation
root and its registered nested children, including selected replay-safe hooks.
The child claim commits its exact ancestry and signal revisions; first poll is
fenced by conversation, selection and task markers. Callback receipt and marker
retirement commit together. Parent cancellation validates the child's committed
terminal evidence and holds its identity lease through settlement. For multiple
unsafe cancelled levels, a terminal ancestor is accepted only after its own
terminal evidence and identity lease have been included in that same parent
settlement; replaced or late evidence blocks the parent callback. A nested receipt
and its exact marker retirement are bound by a same-commit retirement record.
If the process stops after that receipt but before terminal settlement, recovery
rechecks the registration, identity, ancestry, park, selected snapshot and late
outcomes before saving the terminal evidence without replaying the callback.
Older nested receipts without a retirement record require reconciliation; they
cannot be upgraded automatically. Busy identity leases defer reservation while
unrelated graphs continue. A killed callback is
not repeated and requires reconciliation; recovery retires its exact markers.
Nested callback self-wait uses the explicit callback scope, including across
joined tasks. Hosts must keep their registrations and identities stable.

Woken-cancel preparation exposes checked evidence for the exact running attempt
and reuses it in standalone recovery. The checks bind the original park and
prepared arguments and fence joined outcomes. They do not authorize a callback:
the production unhooked opt-in joins conversation owner, registration, abort
and claim/receipt evidence at the relevant boundaries.

`register_conversation_unsafe_durable_tool_with_at_most_once_woken_cancel`
opts an unhooked conversation root or registered nested child into cancellation after a committed park or
an interrupted wake. This changes the persisted registration identity. The
woken path binds the original attempt, cleanup attempt, identity, conversation
and park proof to claim, first poll and receipt; a late Tool result blocks
receipt settlement and remains reconciliation evidence. The callback is dispatched
at most once. A successful callback does not determine the interrupted Tool's
outcome: the task fails for reconciliation and `abort_and_wait` can report
pending cleanup. Woken roots and nested children with unsupported or uncertain
owned work fail closed. Nested claims bind the exact foreground ancestry;
callback markers retire atomically across it. A verified selected after result is
available to the parent as `DurableTaskHost::child_result_with_after`, together with
the uncertain original outcome. Parent settlement fences the child evidence
and retains its identity lease through commit. A stopped callback is never
replayed, and its receipt does not resolve the interrupted Tool outcome.
With the non-default `experimental-graph-revision` feature, a woken root or
registered nested child may also cancel after its recorded foreground
owned-conversation graph has drained, when every task reached through a
conversation edge is replay-safe and terminal.
Legacy stores, missing or changed graph evidence, and unsafe owned-conversation
tasks remain reconciliation-required. All recorded owned conversations are
fenced through first poll and their durable markers retire with the receipt or
unknown outcome. Without this feature, owned-conversation cancellation remains
disabled.
A separate `register_conversation_unsafe_durable_tool_with_selected_hooks_and_at_most_once_woken_cancel`
registration runs the replay-safe selected after hook with fenced memo and
retains its rich result with the callback receipt and snapshot version. An
atomic terminal marker binds the selected result to the failed task. Root
publication rechecks the
selected identity, snapshot, ownership, original wake and absence of late
results; it appends the after output while retaining a Blocked conversation and
the uncertain Tool outcome. A changed snapshot, selection or late result needs
reconciliation. The woken cleanup after hook receives an `interrupted`
diagnostic naming the tool and warning that it may have partially run. This
also applies to a live abort of a woken attempt with an unknown outcome.
When the tool has not reported progress, the hook receives the same message
as a text block to preserve compatibility with legacy text hooks. Receipts
preserve the existing on-disk abort diagnostic so old readers can still
authenticate them. After process loss,
recovery fails the original task for reconciliation and atomically retires only
matching task and conversation start markers. Missing, incomplete or foreign marker pairs
cannot authorize a new callback; the claim and any receipt remain available.

## Opt-in first-poll dispatch

`register_conversation_unsafe_durable_tool_with_at_most_once_park_cancel`
explicitly enables cancellation for an unhooked, conversation-owned root or
registered child with a confirmed park and no live owned children. The host identity must cover
the Tool and cancel handler, and host updates must use its `IdentityHandle`.
The original registration still does not dispatch callbacks and keeps its
existing definition identity. Opting in changes the registered definition identity;
previously parked tasks must retain their original registration and cannot be
silently upgraded. Older claims lacking the claim-time conversation version fail
closed and require reconciliation.

The driver obtains a nonblocking target start lease before committing the
identity-bound claim's conversation and task markers. It holds that lease
through the callback's first poll, and releases it before subsequent polls.
A successful callback receipt and exact marker retirement share one checked
transaction. A callback error, panic, timeout or competing late Tool outcome
is recorded as unknown and requires reconciliation; no subsequent attempt may
redispatch the same claim. A process interruption recovers the original claim
and matching markers into a reconciliation-required terminal task. The callback
is bounded to 30 seconds and must cooperate with cancellation and avoid detached
work. Direct Store writes outside the public mutation APIs are a trusted-host
boundary. Woken cancellation remains unsupported by this opt-in.

`register_conversation_unsafe_durable_tool_with_selected_hooks_and_park_cancel`
records a selected-hook identity and a cancel identity in one definition. It
does not enable callback dispatch. Aborting a parked call still requires
reconciliation; in particular, this registration does not yet authorize the
callback or run the conversation after hook on abort.

`register_conversation_unsafe_durable_tool_with_selected_hooks_and_at_most_once_park_cancel`
is a separate explicit opt-in for a conversation root with selected replay-safe
hooks. Its definition identity differs from the registration-only form; hosts
must retain the original registration for existing parked tasks. Abort cleanup
waits for owned children before invoking the callback and fences unresolved
unsafe descendant evidence at claim, receipt, settlement and publication. The selected after hook
runs with the committed conversation snapshot and prepared arguments. Its memo
operations are durable and fenced by the active cleanup attempt, identity,
claim, snapshot, and start markers. A failed memo operation, hook error or
timeout, or a conflict saving the after result retains a confirmed callback
receipt when it can be safely committed and requires reconciliation for the
incomplete after result. A process interruption before the after result is saved
still requires reconciliation; memo persistence does not authorize another callback. A configured output schema does not prevent this abort path; the host-generated
abort result has no structured output. A hook that attempts to introduce structured
output is discarded before downstream hooks. Woken cancellation is not enabled by this registration. Result publication currently requires the
root adapter in the Harness tool list; an extension-only tool is rejected before
callback dispatch. The abort hook receives the upstream `aborted` diagnostic
with the tool name. When no progress was reported, pi-rs supplies a text block
with the same message for legacy text hooks. It retains the existing diagnostic
marker in the receipt for compatibility.

For checkpointable tools, `DurableTaskHost::report_progress` writes a
replacement snapshot of retained text, details, diagnostics and
truncation counts. Calls commit synchronously and should report meaningful
updates. Each snapshot is limited to 32 KiB encoded and 30 diagnostics. The
write checks the original dispatch intent and active invocation lease,
registration, ownership and abort state. A cancelled attempt cannot change
the snapshot used by cleanup.

The selected cancellation after hook receives the last committed snapshot of the interrupted wake,
or the committed park's snapshot when that wake never reported. A parked
cancellation uses its own committed park. As in upstream's `fromSlot` path,
the host appends the truncation diagnostic after running the hook. The partial
result is supplemental output and leaves the original interrupted execution
uncertain. Tools with existing stores may report without a schema migration.
`DurableTaskHost::append_output` appends text to the current attempt and
publishes the retained head immediately, up to 4 KiB and 2,000 lines. The
combined snapshot still has the 32 KiB encoded limit. `Scheduler::view` and
`Scheduler::watch_view` show the running conversation tool's latest
committed snapshot. `Driver::checkpointable_tool_progress` polls an
individual task, including a nested task. Changing attempts clears the live
output until the new attempt reports. Watches can coalesce intermediate
updates, and the retained park still supplies cancellation evidence.

Use `DurableTaskHost::complete_from_progress` to return the current
attempt's committed text and details through the ordinary result, receipt,
and hook path. `DurableToolStep::Complete` preserves explicit final output,
including empty text. Progress diagnostics and truncation counts remain
metadata of the live or cancellation snapshots. Upstream additionally has
per-tool retention limits, throttled publication, and success-result
diagnostics sourced from progress.

The claim, start-marker and receipt transactions hold the selection gate
from validation through commit. A per-name, nonblocking selection start lease
is acquired before the claim and is wired to release after the callback's first
poll. Selected registry updates return busy during that lease; updates to other
names remain independent. The version 2 receipt contains both the confirmed
callback result and bounded after output in one checked write; the terminal
marker is committed with the task transition. The after hook's conversation
snapshot version is checked in the receipt transaction. Conversation publication checks
the claim, marker, receipt, park evidence and current identity. A process killed
before or during the first poll remains unknown without another dispatch. A
committed after receipt can be recovered after a process stop only when those
checks still hold; a late pending outcome remains available for reconciliation.
Version 1 receipts continue to represent callback-only evidence. Older runtimes
that do not understand version 2 cannot safely publish its after result; keep
the upgraded runtime or reconcile the task before downgrading.

`DurableParkCancel::cancel_scoped` supplies an explicit callback scope. When a
callback uses a joined Tokio task, it must pass the scope into that task and
run its work through `scope.scope(...)`; task-local state is not inherited by
`tokio::spawn`. This lets same-target retrying signal and abort operations reject
self-wait. Without the scope, use a cancellation token or an explicit timeout
for retrying operations, and join every spawned task before returning. The
30-second callback timeout cannot preempt blocking work or join detached tasks.

Conversation saves acquire a shared mutation lease and check the durable start
marker in the same checked commit. A task-input admission moves that lease to
its prepared settlement, retaining it through retries until commit or disposal.
While a callback marker exists, the internal abort-cleanup reservation checks
the original claim, attempt, owner, definition identity and both markers in one
transaction. External cleanup work is deferred while the unsafe checkpointable
root remains live. Direct writes to the store remain outside these API fences.

If writer contention prevents a selected cancellation receipt commit, the
completed callback result, selected after result, identity and lease stay pending.
By default the driver does not retry that receipt and returns the result for
reconciliation on shutdown. Indeterminate commits remain unresolved.

The experimental `experimental-graph-scope` feature retries only a definitely
unstarted write and never reruns the callback. It checks task, ownership and
conversation mutations against the boundary captured before callback start.
Changes in the affected graph leave the receipt pending; unrelated graphs can
continue and do not invalidate it.

When both experimental features are enabled, graph-revision protocol v4
blocks older raw SQLite writers rather than letting graph-scope track their
writes. Installing or upgrading that protocol on disk requires exclusive
scheduler ownership; a concurrent opener may need to retry. A database
protected by graph-revision cannot be opened by a build lacking that feature.
Legacy stores remain ineligible for owned-conversation cancellation because
their pre-migration graph history cannot be proven.

Interrupted-woken cancellation drains foreground task descendants before the
parent callback. When a foreground owned conversation is present, driver
recovery atomically preserves the wake and marks the foreground graph for abort.
Without `experimental-graph-revision` the parent callback remains disabled for
this case. With the feature, callback admission and result publication require
the authenticated drained graph described above. Invalid wake, binding, legacy,
or unsafe owned-child evidence remains blocked for reconciliation; it does not
authorize an external callback.

The sections below describe the earlier stages; references to dispatch being
disabled apply to those stages and to the original registration.

## Historical design notes

The remainder records the earlier, pre-dispatch design and its open questions.
The opt-in status and limits above supersede statements below that dispatch is
disabled. The scheduler defers conversation-owned
interrupted wake or parked-abort recovery and its owned task graph until a
Harness is bound; unrelated tasks continue. Binding triggers re-evaluation,
which still uses the existing refusal for unsupported cancellation. Standalone cancel registrations must
not be attached to a conversation as a substitute.

Upstream `packages/durable/src/harness/tool.ts` invokes Tool cancellation for a
committed park and an interrupted woken execution, and can run the abort result
through after hooks. pi-rs currently retains external outcomes as uncertain and
requires reconciliation; it does not provide that conversation cancellation API.

The existing standalone claim, dispatch and abort-receipt paths explicitly
require a standalone admission. Removing that restriction alone would omit the
conversation's root binding, active attempt, selected extension identity and
abort state from the checked transactions. Normal conversation intent checks
also reject an abort-marked conversation and cannot be reused unchanged.

A root-owned unsafe Tool registered for cancellation can write a claim for a
committed park after its owned work is drained. Version 2 claims contain an
immutable claim ID, original cleanup attempt and lease, and an at-most-once
callback policy. A dependent transaction must carry the version check returned
by claim reading. Version 1 claims lack the ID and policy; they cannot be
safely upgraded automatically and require explicit reconciliation. The claim does not dispatch the
callback and is followed by a reconciliation-required task failure. Its commit
checks the conversation, task and park evidence; the selected Tool identity
lease is held through the commit. Nested roots, interrupted wake cancellation,
callback dispatch and receipt settlement remain unsupported. Registrations made
without an IdentityHandle use an older definition identity and cannot resume
under the new claim registration; reconcile them before upgrading.

Unhooked unsafe conversation Tools may register a park-cancel handler using
`register_conversation_unsafe_durable_tool_with_park_cancel`. The host supplies
an identity that must change with handler implementation or configuration;
that identity is included in the persisted task definition. Reopening a pending
call with a different identity is rejected. This registration retains the
handler but does not dispatch it or enable external cancellation. Hooked registrations
and callback retry policy are not included in this initial registration API.

A preliminary receipt write transaction checks the live claim, lease,
conversation binding, owner graph and park evidence atomically. It is exercised
only by a test-only synthetic receipt; no callback is invoked and this record
is not proof that external cleanup occurred. Stopped-root test receipt recovery checks a terminal marker written in the
same commit as the task failure, the claim and receipt, conversation binding,
park provenance and late-result fence. The marker carries the original claim,
attempt and running task version; the task and marker commit identities must
match. Recovery remains limited to a failed, abort-marked unhooked root while
the conversation retains its pending binding. It does not authorize callback
dispatch or establish that a callback ran.

The scheduled worker's Idle-to-ModelReady input placement now takes the
callback-start gate without blocking. If it is busy, the uncommitted placement
is discarded and the worker retries from durable state. Other save and direct
Harness paths do not yet take this gate, so it does not authorize dispatch.

The direct `Harness::reset` and `Harness::withdraw_submission` paths also try the gate before constructing or
saving a reset, returning `TaskPublicationBusy` for the caller to retry. This
is not an automatic retry. Other direct mutation APIs (input and write
admission, session transactions, reset-with-blocks, abort and
extension selection) and the general Harness save/commit paths have not been
connected. Some of those compose task and document writes or use the blocking
conversation fence; their lock ordering and retry owners still need separate
verification before dispatch can be enabled.

Mutation leases may overlap one another; the callback first-poll lease is
exclusive against all of them. Durable transaction checks remain responsible
for conflicts between concurrent mutations. This removes gate-induced Busy
between ordinary mutations without authorizing callback dispatch.

A nonblocking target-specific start lease can bracket exactly the first poll
of a future without holding registry, task or poll mutexes. It is a primitive
only: callback dispatch and most mutation paths do not yet use it. Existing
`try_fence` still acquires all registered start gates and can defer unrelated
graphs; blocking abort and signal delivery are not protected by this primitive.
The task wake and signal revision must be checked before dispatch is enabled.

Deferred task cleanup now discovers its foreground conversations, takes only
those poll and start gates, and repeats graph discovery under the task gate
before committing. A newly reached conversation causes a non-mutating retry;
a removed edge permits a conservative extra fence. This applies only to the
nonblocking task cleanup and settlement paths. Direct abort, signal delivery,
and other blocking graph fences remain outside this change. The controls
registry is still held through commit. These remaining boundaries must be
addressed before the callback can be dispatched.

Harness-mediated conversation signal delivery now takes the target mutation
lease and checks its signal revision in the same transaction as the receipt.
This excludes a callback first poll and allows independent conversations to
progress. A durable signal-start marker protocol additionally makes public
`Inbox` receipt writes and prepared wake commits check the absence of the
marker in the same Store transaction, including writes from a separately opened
Store. A marker-start candidate checks the conversation signal revision, and
retirement checks the exact marker version and value. A marker surviving a
crash blocks the target until reconciliation; it does not block another
conversation. These helpers are not connected to callback dispatch and are
not by themselves authorization to invoke it: the start transaction must also
fence the claim, identity, task and task-signal revision, owner, abort, late
outcome and selection. Public `Inbox` APIs must retain their returned checks;
discarding them or writing directly through raw `Store` is outside the
cooperating host trust boundary.
A separate per-task durable marker protocol now fences the task record and
signal revision at start, and makes public task signal delivery and task wake
transactions check for marker absence. The scheduler leaves an affected waiting
task parked and periodically retries after marker retirement. The start and
retirement helpers still require the owning claim and graph checks; they are
not connected to callback dispatch, and a root marker alone does not cover a
nested task graph.

Direct abort transactions now check marker absence for their discovered tasks
and conversations; an existing marker makes abort return busy without writes,
and a concurrent marker insertion forces transaction conflict and rescan.
Deferred task cleanup retries this busy condition. The synchronous abort and
signal APIs still expose busy to the caller. The async `abort_and_wait` paths,
`Inbox::send_with_retry`, `Scheduler::send_signal_with_retry`, and the task
`Driver` signal retry methods yield and retry marker busy; signal retries take
cancellation tokens. Existing synchronous calls do not automatically retry.
Generic public task save and update batches now also check marker absence;
known pre-transaction conflicts defer reservation instead of poisoning the
driver. The async `abort_and_wait` paths discover and fence only the reached
conversation graph, repeat discovery under the task gate at commit, and yield
and retry on busy. Explicit cancellation-token variants stop the wait; if
cancellation occurs after the abort commit, it does not roll back that commit. The synchronous direct abort API still takes the legacy
global poll fence; full graph marker coverage and the composed callback start
transaction remain unconnected. Callback dispatch remains disabled until
every boundary and retry path is complete.

The pre-dispatch conversation cancel claim transaction checks the root task
signal revision and conversation signal revision and stores a versioned sidecar
with those observations. The separate start-marker transaction rechecks that
sidecar, the live claim, attempt and identity lease, conversation and selection,
park proof, late outcome, and child graph; it commits the conversation and task
markers together. A public Inbox or task signal write after the claim makes the
start transaction fail closed. Claims created by an older version without the
sidecar require reconciliation and cannot create start markers.

A test-only driver route exercises marker creation without polling a callback.
An actual process-kill test reopens the Store and verifies that both markers
remain equal and continue to block the corresponding Inbox and task signal.
It does not establish callback execution or recovery after dispatch.

The start markers are evidence and gate cooperating writes; they are not an
execution claim. Their creation and retirement must not be used to dispatch or
re-dispatch a callback. Callback dispatch and the at-most-once first-poll
protocol remain disabled, and direct raw Store modifications remain outside
the cooperating host trust boundary.

The `Scheduler::schedule` worker also fences its ModelReady-to-ModelRunning
save before model dispatch. Busy leaves the durable state unchanged and retries
through the scheduled worker. This does not yet fence the general Harness save
path, post-effect result saves, signal delivery, or blocking abort.

A safe implementation needs all of the following before dispatch is enabled:

* Bind the callback identity, retry policy, Tool identity and selected hook
  registration into an explicitly opted-in conversation task definition. A
  host identity lease must cover mutable Tool and callback configuration through
  the callback. Busy must defer; changed identity must fail closed.
* Validate the exact TaskPending root binding and tool attempt, each task owner
  and abort generation, live cleanup attempt and lease, and current selected
  hook registration. Include the relevant version checks in claim, immediately
  before dispatch, callback receipt and final conversation settlement. Define
  separate checks for explicit conversation abort and interrupted-wake
  recovery; an abort-marked graph cannot use ordinary admission checks.
* `Scheduler::attach` calls reconciliation before `bind_harness`. The unbound
  scheduler now defers eligible cancellation roots and their owned tasks from
  recovery, wait polling and reservation. Binding requests re-evaluation; this
  does not yet authorize conversation cancellation or supply conversation proof
  to the descendant-abort transaction. Busy proof acquisition still needs a
  bounded automatic retry without starving unrelated tasks.
* Preserve the original park proof and prepared arguments, woken intent, joined
  result and late receipt independently. A callback claim is not proof of its
  completion; non-idempotent claims cannot be replayed after interruption.
  An uncertain Tool outcome must remain visible even if cleanup returns.
* Do not hold a blocking extension-selection or scheduler lock while calling
  user code. Define how selected-hook changes are fenced across callback start
  and return, including reentrant host updates, before enabling hooked cleanup.

Required real-driver coverage includes parked abort and woken interruption,
restart during claim and callback, child-drain ordering across multiple levels,
late receipt races, replaced task/conversation/selection/attempt evidence,
identity busy and reentrant update, callback failure and retry authorization,
and process kill/reopen. Until these paths are implemented and verified, the
existing standalone-only guards and conversation fail-closed behavior remain.

## Nested cancellation status

This branch connects explicit at-most-once park cancellation for conversation-owned
nested tools, including selected replay-safe hooks. Claim, marker, receipt and
terminal evidence are checked against the full ancestry; parent claim and
settlement authenticate the child evidence while holding selection and identity
leases. Real-driver tests exercise unhooked and selected child-to-parent cancel,
late outcome and signal conflicts, and callback kill/reopen. A selected parent's receipt survives process loss and recovers after checking
the child evidence; a late child Tool result forces reconciliation.
Woken cancellation remains unsupported. This branch does not solve durable
publication fencing or the associated owner reacquisition race.

## Historical nested design notes

The following notes describe earlier stages; the status above supersedes their
statements that dispatch and parent evidence consumption are unconnected.

The provisional nested cleanup conversation check walks and version-fences the
exact task ancestry, then binds it to the pending root, selected registration,
conversation snapshot and root capability restrictions. It is evidence for a
future child claim transaction, not authorization to run a callback. The
cleanup attempt and identity lease, park, signal revisions, claim, first-poll
markers, callback receipt and parent settlement still require their own
composed checks. Child callback dispatch remains disabled.

A separate provisional nested-claim ancestry sidecar captures the full
child-to-root chain and each task's version and signal revision. It can be
composed with a claim and later checked while creating the authenticated start
markers, so a signal or owner change between the claim and first poll causes a
conflict. Its reopen and ancestor-signal race are tested, but neither the claim
nor dispatch calls it yet; the sidecar alone does not authorize a callback.

An experimental, test-only nested path now composes the child claim with the
ancestry sidecar, creates the full marker chain, polls an unhooked cancellation
callback once under the conversation start lease, and saves its receipt while
retiring the markers in one checked commit. Real-driver tests reject an
ancestor signal or late Tool receipt arriving between claim and marker creation;
a process killed during callback leaves its claim and ancestor markers durable.
On real-driver reopen, the original interrupted cleanup is failed for
reconciliation and its authenticated markers are retired atomically; the
callback is not rerun. This path is not enabled in production. In particular,
parent settlement does not yet consume a successful child. A test-only path
commits the cancelled child and its terminal evidence together; a late Tool
receipt arriving at settlement forces reconciliation. A selected-child test
also pins selection through first poll and runs the replay-safe after hook with
fenced memo before its version-2 receipt. These paths are not enabled in
production.

The provisional nested-success reader checks the claim and ancestry sidecar
were co-committed, marker creation preceded the callback receipt, and the
receipt preceded the atomic task and terminal-evidence commit. It checks the
park and late-outcome fence, registration identity, marker retirement and
current ancestry, and returns a host identity lease plus store checks. A
separate Harness check binds an already-cancelled child to the current root and
selection. Neither check is wired into parent settlement; a caller must hold
the selection gate and the returned identity lease through the parent commit.

The experimental `experimental-graph-scope` feature records before and after
values for task, ownership-edge and conversation writes. When enabled alone,
it also tracks writes by older open SQLite connections; when graph-revision is
also enabled, protocol v4 rejects those writers instead. It checks the union of current and historical
ownership paths so transient creation, deletion and reparenting are not lost.
Malformed or oversized records and boundaries older than the last 4,096
history entries fail closed. History values are limited to 16 KiB each and
keys to 512 bytes; larger values also fail closed. Before loading graph data,
the feature rejects scans exceeding 16 MiB or 100,000 current-plus-history
records. These database-wide limits can conservatively hold a receipt even when
only an unrelated graph is large. The size checks and graph traversal run inside
the receipt's SQLite write transaction, so other writers can wait for a large
scan even when their graphs are independent. These limits cap a single scan;
they do not establish a latency guarantee. This feature is disabled by
default pending broader compatibility and performance validation. Databases that already contain the older key-only history retain it without a
size limit for compatibility with older readers, so their total database growth
remains unbounded. New feature-enabled databases only install the bounded v2
history.
New databases opened without the experimental feature do not install either
history. Existing v1 triggers are left in place: removing them while an older
process is still using the database could invalidate that process's fences.
The v2 row and value limits bound retained payloads to approximately 130 MiB
plus SQLite index, page and WAL overhead. An older experimental v2 schema with
different trigger definitions is rejected on reopen; mixed versions require
coordination rather than automatic replacement. SQLite WAL growth can still
exceed this bound while long-running readers prevent checkpointing.

For a store used with both experimental features, stop and join its existing
scheduler before opening it with the new binary. On Unix the protocol migration
requires the scheduler owner lock; an active owner prevents migration. Preserve
a backup before migration if returning to an older or default binary may be
necessary. The v4 store cannot be opened by the current default build, and
restoring the backup also discards writes made after that backup. Do not run old
and new schedulers against the same store.

An older binary predating the protocol check may still open a migrated store
after the new scheduler stops, but its writes fail because that connection does
not provide the v4 SQLite function. This is a write fence, not a guarantee that
all old binaries refuse to start. Verify the selected binary and its features
before restarting a migrated store; do not treat a successful old-process start
as evidence of compatibility.

A synthetic release build on Apple M5 Pro measured 40 SQLite checks per case
with both experimental features compiled in. Each independent root had one
task and one conversation record with an 800-byte payload. Checks were spaced
20 ms apart, with up to 1,024 unrelated mutations between the callback boundary
and the checks. A second connection attempted an unrelated write every 2 ms.

| Independent roots | Scoped checks that succeeded | Check p95 | Unrelated writer p95 |
| ---: | ---: | ---: | ---: |
| 64 | 40 / 40 | 4.87 ms | 5.33 ms |
| 1,024 | 40 / 40 | 27.00 ms | 24.58 ms |
| 4,096 | 40 / 40 | 35.06 ms | 45.30 ms |
| 8,192 | 0 / 40 (scan budget) | 19.70 ms | 25.86 ms |

Keep both features opt-in. The scan limit already prevents every check in the
8,192-root synthetic case, and the v4 writer fence requires a backup to return
to a standard build. Promotion requires a representative store with no
scan-budget failures within the supported workload, an agreed write-latency
and reconciliation budget, and a successful restore drill.

### Multi-task graph checks

A second release-build drill on macOS arm64 at `22e08e2a5` used one
conversation, four related tasks and three versioned documents per root.
Four connections each wrote 24 times. In the mixed workload two connections
used graph checks. Each write carried 800 bytes. A separate run added 1,920
unrelated updates in batches of 160, checking the same boundary four times
after each batch.

| Roots | Ordinary writer p95 | Ordinary writer p95 with checks | Mixed checks refused | Checks refused as history grew |
| ---: | ---: | ---: | ---: | ---: |
| 768 | 12.993 ms | 106.298 ms | 0 / 48 | 28 / 48 |
| 1,536 | 12.718 ms | 43.667 ms | 48 / 48 | 48 / 48 |

The larger graph occupied 24,049,944 bytes before any new history. The
smaller graph crossed the 16 MiB limit between 800 and 960 updates. Root
count alone cannot predict admission. In the larger drill the standard
backup, v4 migration with reopen, and restore with verification took 652,
337 and 2,140 ms. The corresponding v3 timings were 452, 229 and 1,385 ms.
The v3 writer could reopen and write the restored copy. On the standard
source's backup, migrated and restored copies, six interrupted reservations
required reconciliation and six became retryable, with no handler dispatch.

Keep both experimental options disabled by default. Treat any scan-budget
refusal in a representative workload as a blocker for promotion. Preserve
the original boundary and the recorded receipt. Reconcile external effects
before retrying. A fresh boundary can miss intervening changes. If a rollback
is necessary, account for writes since the backup before switching stores.

### Image and row limits

On `6437dae40`, a Code Mode image result made the scan budget relevant
even with two conversations. The drill used a 3,339,667-byte PNG, a
loopback adapter and a process restart after the image was persisted.
Each conversation had four tasks. The second conversation used the same
image bytes. The copies were migrated to v4. There was no graph history
after the boundary. On each copy, one connection alternated 24 ordinary
800-byte writes with 24 writes checked by `GraphUnchangedSince`.

| Layout | Current graph rows | Key and value bytes | Ordinary writes accepted | Checked writes accepted |
| --- | ---: | ---: | ---: | ---: |
| First conversation only | 5 | 8,913,392 | 24 / 24 | 24 / 24 |
| Both conversations together | 10 | 17,827,005 | 24 / 24 | 0 / 24 |
| Second workload started in a separate database | 5 | 8,913,619 | 24 / 24 | 24 / 24 |

All 24 rejected writes returned a conflict and left their target keys
absent. The result depends on the serialized graph size across the entire
database. It does not imply a fixed limit on the number of images. Keep
related tasks and conversations in the same store when they share ownership
or must commit atomically. The separate-store trial started from an empty
database and did not split existing state.

An independent test with minimal task and conversation records kept the
scan below 11 MiB. The check accepted 100,000 rows and refused 100,001,
both for current rows alone and when one row came from history. Ordinary
writes still succeeded. Run the regression test with
`cargo test -p durable-store --all-features --lib experimental_scope_counts_current_rows_and_history_together`.

### Migration and restore drill

On Unix, `durable-graph-rehearsal` takes a standard Durable database or a
v3 experimental database and creates a private output directory. It makes a
consistent backup, a v4 migration copy, and a copy restored in the input format. It
reports the original graph protocol (null for a standard database), record
counts, and elapsed times. The source is opened read-only. The checks compare
existing commit history, document revisions, fork cuts, and task document
ownership in addition to the live entries. On older sources with document
history, the migration check also verifies the first application history
boundary and the live application entries seeded there. Restoration still
verifies the original pre-initialization history.

1. Stop the scheduler and let all workers release the database. On Unix, run
   the migration only once the selected binary can acquire the owner lock.
2. Create a consistent SQLite backup at a new path with the SQLite backup API
   or `VACUUM INTO`. Check the copy with `PRAGMA integrity_check`. Keep the
   backup and the pre-migration binary together.
3. Open a separate copy with both experimental features enabled. Verify it
   reopens, retains task and document records, and accepts new work. Confirm
   that the tested old writer cannot change this migrated copy.
4. Restore the pre-migration backup to another path and open it with the old
   binary. Confirm that it contains the backup cut and excludes post-cut
   writes. Preserve the migrated copy and its SQLite sidecars while checking
   whether those later writes need reconciliation. Switch to the restored
   path only after that decision.

The SQLite regression drill populates a v3 WAL database with 64 independent
groups, each containing a conversation record, a parent and child task, and a
document. It creates a consistent backup, migrates to v4, writes new data,
and checks that the old writer is fenced. The restored v3 copy contains all
256 original rows and can write again. The fixture models graph shape and
backup ordering.

A separate macOS rehearsal used a standard SDK build with a local model and
tool to generate 16 parent conversations and 16 historical forks. The backup
contained 2,128 rows, including 32 conversations and 32 documents, and was
5,431,296 bytes. The v4 and restored standard builds reproduced the same
messages, submissions, tool results, 720 history events, and both the current
and historical document revisions. Both copies accepted 16 new forks from
historical cuts and returned each original submission on retry. The standard
build rejected the migrated copy, and the source database hash was unchanged.
This local run measured 1,047 ms to back up the source, 137 ms to migrate and
reopen it, and 1,487 ms to restore and verify the backup. Production-scale
migration and recovery timing still need measurements on a representative
copy.


A synthetic legacy document-heavy database with 4,096 live documents and
4,096 application logs exercised initialization of the missing application
history boundary. Migration preserved all 16,384 existing revisions and
seeded 4,096 application rows at the new boundary. Restoration retained the
original revision and row count. The source hash was unchanged. For this
21,217,280-byte backup, the rehearsal reported 41 ms to back up, 34 ms to
migrate and reopen, and 490 ms to restore and verify.

The runtime rehearsal also exercises an upgrade with parked work. It creates
16 conversations waiting on typed hook signals and 16 historical forks using
the standard SDK. It saves the task and submission IDs, original fork entry
IDs, and history cursors before taking the backup. Both the migrated v4 copy
and the restored standard copy must reproduce the captured history, create
new forks with the original document values, and complete the same 16 tasks.
Each task accepts its first signal once, recognizes the duplicate, and consumes
the second signal before running the tool exactly once. The standard runtime
must reject the v4 copy. Application writes performed on the migrated copy
must remain absent from the restored copy.

A macOS run used a 1,277,952-byte backup with 656 live rows, including 32
conversations, 16 parked tasks and 32 documents. Backup, migration and reopen,
and restore verification took 14 ms, 11 ms, and 31 ms respectively. The source
SHA-256 stayed the same. Both copies completed all parked tasks and verified
the saved cursors and original document values. This run covers recovery
behavior at the fixture's scale. The scan-budget results still support keeping
both experimental features opt-in.

The typed-document extension of this rehearsal was run against `main`
`43765fde7` and the migration tooling. The standard source contained 32
conversations, 16 parked tasks, and 64 documents, with 720 live rows and a
1,323,008-byte backup. Backup, migration and reopen, and restore verification
measured 3 ms, 7 ms, and 22 ms on macOS. Both copies retained the original
document incarnations and branch-local values, and a new historical fork
received a distinct incarnation. Both copies migrated the document schema
without changing its incarnation and assigned a new incarnation on retirement
and recreation. All parked tasks resumed, the standard build rejected the v4
copy, and the source SHA-256 stayed unchanged. These timings describe the
fixture. Both experimental features remain opt-in because of the scan limits
measured above and the requirement to have a pre-migration backup to restore
a database for the standard build.

A further isolated rehearsal on macOS used the checked-in synthetic stores
from old `a587016` and `7f5fd45` binaries, at parked, cancel-claimed, and
cancel-receipted boundaries. All six produced matching v4 and restored cuts;
the rehearsal's simulated legacy SQL writer was rejected on v4. With both
experimental features, the migrated copies preserved the original evidence,
required reconciliation for these incompatible registrations, and kept the
old cancel and abort callback counts at zero. A separate `216a7eb` second-park
store completed its recorded continuation on the migrated v4 copy and on the
restored standard copy. The manual tests consume only isolated copies.
Remaining validation covers live-service recovery, other old binaries,
Windows, and production-scale performance.

Run the ignored fixture against a new temporary directory on Unix.

```sh
export PI_GRAPH_REHEARSAL_DIR=$(mktemp -d)
run_runtime_rehearsal() {
  cargo test --locked -p pi-rs-durable "$@" \
    --test conversation_checkpointable_multi_hooks \
    graph_rehearsal_with_parked_conversations -- --ignored --exact
}
PI_GRAPH_REHEARSAL_MODE=seed run_runtime_rehearsal
cargo run --locked -p durable-store \
  --features experimental-graph-scope,experimental-graph-revision \
  --bin durable-graph-rehearsal -- \
  "$PI_GRAPH_REHEARSAL_DIR/source.sqlite" "$PI_GRAPH_REHEARSAL_DIR/rehearsal"
PI_GRAPH_REHEARSAL_MODE=reject run_runtime_rehearsal
PI_GRAPH_REHEARSAL_MODE=migrated run_runtime_rehearsal \
  --features experimental-graph-scope,experimental-graph-revision
PI_GRAPH_REHEARSAL_MODE=restored run_runtime_rehearsal
```

To include packed history, use `PI_GRAPH_REHEARSAL_MODE=seed-packed` for
the first invocation above in a fresh directory. The fixture saves the original
entry IDs and cursors, packs the transcript and aged fork snapshots in pages
of seven, and reopens the database between the two fork age observations.
Both the migrated and restored runtimes read the saved prompts by their
original IDs and create new forks from the saved positions.

A macOS run packed 16 transcript entries and 160 fork snapshots. The backup
contained 737 rows, including 32 conversations, 16 parked tasks and 64
documents. Backup, migration with reopen, and restore verification took
186 ms, 241 ms and 113 ms respectively. Both copies resumed all 16 tasks.
The standard runtime rejected the migrated database. The source SHA-256 was
unchanged. These are fixture timings. Both graph features remain opt-in.

A Linux ARM64 run on `de9789eb64` used Rust 1.89.0 and one container CPU.
The expanded fixture generated 64 parent conversations, 64 historical forks,
64 parked tasks, and 256 live documents. Each parent prompt included 512
segments with distinct UUIDs. It packed 64 transcript entries and 640 fork
snapshots. Page reclaim reduced the database from 31,055,872 to
22,622,208 bytes. A read-only comparison of 14 tables found all
9,608 rows unchanged across reclaim. The migration tool reported 2,945 live
records at the backup cut.

| Operation on the reclaimed database | Elapsed time |
| --- | ---: |
| Create a consistent backup | 1,675 ms |
| Migrate the copy to v4 and reopen it | 487 ms |
| Restore and verify the standard backup | 2,127 ms |

The standard runtime rejected the v4 copy. The migrated and restored runtimes
read the saved entry IDs, history cursors, and document incarnations, created
new forks at the recorded cuts, and resumed all 64 parked tasks. The source
SHA-256 stayed unchanged during backup, migration, and restore. The runtime
checks also exercised document migration and duplicate submissions. They took
548 seconds on the migrated copy and 951
seconds on the restored copy. These are synthetic fixture timings. Keep both
graph features opt-in pending verification of production write latency
and physical failure recovery.

The separate `durable-store` test
`full_database_during_index_creation_preserves_packing_cursor_and_history`
limits one SQLite connection with `max_page_count`. It verifies that a
`SQLITE_FULL` error while creating the packing index leaves the original
record and cursor usable after reopen. Retrying preserves the bytes, version
and commit sequence.

An isolated Linux guest also exhausted a 32 MiB ext4 data volume. The OS
returned `ENOSPC` and the store reported `SQLITE_FULL`. After a forced VM
stop and restart, both committed keys retained their versions, the failed
overwrite and insert were absent, and a new commit succeeded after freeing
space. Four additional hard stops during multi-key WAL writes preserved
all acknowledged commits with no partial transactions. All integrity checks
passed. These runs leave physical power loss and host cache loss untested.

The checked-in stores can also exercise both sides of unsafe park recovery.
Make an isolated copy of each input before running the rehearsal.

```sh
rehearsal_root=$(mktemp -d)
graph_features=experimental-graph-scope,experimental-graph-revision
legacy_fixtures=crates/durable/tests/fixtures

run_store_rehearsal() {
  source_copy="$rehearsal_root/input-$(basename "$1")"
  cp "$1" "$source_copy"
  cargo run --locked -p durable-store --features "$graph_features" \
    --bin durable-graph-rehearsal -- "$source_copy" "$2"
}

for source in "$legacy_fixtures"/park-cancel-cross-version/*.sqlite3; do
  name=$(basename "$source" .sqlite3)
  run_store_rehearsal "$source" "$rehearsal_root/$name"
done
run_store_rehearsal "$legacy_fixtures/unsafe_first_park_216a.sqlite" "$rehearsal_root/first"
run_store_rehearsal "$legacy_fixtures/unsafe_second_park_216a.sqlite" "$rehearsal_root/second"

run_graph_test() {
  variant="$1"
  shift
  if [ "$variant" = migrated ]; then
    PI_GRAPH_REHEARSAL_VARIANT="$variant" \
      cargo test --locked -p pi-rs-durable --features "$graph_features" "$@"
  else
    PI_GRAPH_REHEARSAL_VARIANT="$variant" cargo test --locked -p pi-rs-durable "$@"
  fi
}
for variant in migrated restored; do
  PI_GRAPH_REHEARSAL_CROSS_ROOT="$rehearsal_root" run_graph_test "$variant" --lib \
    rehearsed_cross_version_park_cancel_stores_preserve_evidence -- --ignored
  PI_GRAPH_REHEARSAL_DIR="$rehearsal_root/first" run_graph_test "$variant" \
    --test unsafe_async_park rehearsal_legacy_unsafe_park_still_requires_reconciliation -- --ignored --exact
  PI_GRAPH_REHEARSAL_DIR="$rehearsal_root/second" run_graph_test "$variant" \
    --test unsafe_async_park rehearsal_second_park_uses_bound_prior_checkpoint -- --ignored --exact
done
```
