# Bounded job lifecycles

A persistent run can outlive every caller and worker. Each new generic
run has a finite grant of execution time. Waiting consumes time even
when the run owns no worker. The engine can stop a queued or paused
run without calling its handler.

A grant answers how long the run may continue. A lease identifies the
attempt allowed to act. A control revision identifies who can change
a run. Renewing a lease, handing over control and reconnecting a client
leave the grant unchanged.

## Choose a lifecycle

Use one finite run for an export or approval. Use a calendar or event
trigger for repeated independent work. Reserve a longer-lived grant for
work that must preserve its identity between interactions.

| Class | Eligibility | Last possible execution |
| --- | --- | --- |
| `finite` | Default for every definition | Start plus the pinned lifetime |
| `renewable` | One definition named by the platform operator | Up to twice the original lifetime with explicit extensions |
| `continuous` | One definition named by the platform operator | End of the most recently approved window |

The policy is per tenant. A single policy can select one eligible definition
ID and class at a time. Other definitions and new children are finite.
A tenant operator can extend an eligible root before its deadline. Both
the current and pinned policies must permit it. The resulting expiry can
be at most the shorter of the two allowed lifetimes ahead of controller
time. Every grant change requires the expected revision and a reason.
Stopping renewals lets a continuous job expire. Extensions never replenish
other budgets. Even continuous work eventually needs a successor run
when it exhausts a cumulative limit.

The [operator guide](LIFECYCLE_API.md) includes HTTPS requests, Go examples,
roles and audit lookup. A job writer cannot change its own limits.

## Default budgets

These are the v28 through v34 [defaults](../lifecycle.go). A platform operator can
replace the complete policy. Individual limits are pinned at launch.
Tenant ceilings apply to subsequent growth immediately. A lower ceiling
does not evict an owner or erase a receipt.

| Scope | Limits |
| --- | --- |
| Run time | 24 h lifetime, 6 h idle, 1 h paused, 30 min continuous resource hold |
| External operations | 1 s minimum between an action result and the next poll or reconciliation in `operation/1` |
| Cumulative run work | 10,000 attempts, 10,000 actions, 50,000 nonterminal steps, 256 MiB logical history |
| Spawn tree | 128 descendants across all generations |
| Tenant concurrency | 64 running, 256 paused, 4,096 pending, 128 held resources |
| Tenant retention | 1,000,000 actions and 16 GiB logical history |

Durations must be positive and at most 365 days. Zero descendants disables
spawning. All other lifecycle counts and byte ceilings must be positive.
Existing tenant, group, trigger, worker, grant, inbox, activation and
configuration checks also apply. Configure [retention and record limits](../../../pkg/db/jobs_limits.go)
for stored runs, inbox and activation traffic, especially for legacy work.

## Admission and contention

A new grant must fund the launch and a first claim with some history left
over. At the exact limit the owner would already have lost execution
permission. A normal empty launch costs 16 KiB and its first claim 8 KiB.
A 24 KiB grant is rejected. One additional byte permits the claim but does
not reserve any subsequent decision. Size budgets for actual payloads,
renewals and the intended number of transitions. An initially paused job
also needs the resume receipt. Calendar occurrences use their own actual
charges. An impossible batch or spawn fails atomically with
`lifecycle_limit` and creates no new pending job.

If an existing unowned job becomes ready with too little pinned history
for another claim, its expiry becomes due immediately. This includes a
handover whose context increases the cost of the next receipt. A smaller
handover later cannot reopen an elapsed grant. Temporary tenant
pressure instead defers discovery. Increasing available tenant capacity
can make that same run eligible again. A rejection receipt keeps its
original meaning even after a policy change.

Discovery checks tenant grants, all required devices and any associated
gateway in one read transaction. It skips unavailable resources and
revoked grants without proposing a claim or storing a rejection receipt.
A release or restored grant wakes local and remote dispatch loops through
a shared notification. Polling still works after a missed wake or restart.
A competing claim or revocation can win between discovery and commit.
The losing dispatcher backs off exponentially, capped at five seconds per hint,
with at most `ScanLimit + MaxConcurrent` remembered identities. A single
timer wakes the dispatcher after backoff even if a release arrived during
that delay and the regular polling interval is longer. These are
local scheduling hints. Every attempt still needs a fresh replicated claim
and all existing owner, epoch, channel, routing, quota and grant checks.

## Deadlines and progress

The controller stamps a proposal with its own observation time. That
time travels in the replicated command. Replicas never consult local
clocks to apply it. Retrying the original immutable request later preserves
its fingerprint and original response. The client's timestamp still
participates in existing ordering and admission checks. Resume uses the
controller observation for the lease and timer. A claim rechecks a future
wake before assigning an owner or reserving resources. This also covers
older runs marked ready too early. Only a matching event can bypass that
timer, and it remains queued for the worker.

The effective deadline is the earliest of the following applicable times.

| Clock | Origin | Ends or moves when |
| --- | --- | --- |
| Lifetime | Admission, including time spent queued | An authorized extension moves the expiry |
| Idle | Admission or last recorded progress | A successful non-observation action, a changed checkpoint decision or consumption of a non-operation command |
| Pause | First committed pause intent, including launch paused | Acknowledged resume clears the pause clock |
| Resource hold | Claim with one or more resources | Verified release ends the hold. Reattaching the same reservation preserves its clock |

A lease renewal, read, queued event, pending poll, resume, handover or
grant extension cannot reset idle time. A pause is charged from its
request, even while the worker is settling an action. A pause that
retains a device continues using the same hold clock. A detached
[logical reservation](../handlers/OPERATIONS.md#worker-independent-reservations)
returns running quota and keeps the held-resource charge, even while
paused. A reattachment consumes a new attempt and uses the original
hold deadline. An operation that
legitimately needs eight hours of observation needs an idle allowance
covering that wait. Set its handler deadline earlier than the engine
deadline if the provider requires an explicit cancellation or final check.

The state machine checks permission on new work. A leader scans a paged
due index for unattended runs. An expiry command must match both the
grant revision and the exact deadline. A stale page cannot revoke an
extension. An already observed expiry remains effective even if an older
proposal arrives after a late result. The worker caps driver time and
remote execution authority at the grant it received for the action.
Clock discipline, quorum and a running maintenance service remain
necessary. During an outage, durable cleanup can occur later than the
deadline. The deadline cannot physically interrupt an uncooperative driver.

## Expiry diagnostics

Read `Lifecycle.ExpiryCause` through `Handle.Lifecycle` or the
`expiry_cause` field of the lifecycle HTTP response. The first observed
cause is stable across late settlements, retries and snapshot restore.
The operator reason remains separate. An active grant, a manual revocation
before expiry or a historical record without a recorded cause can have
an empty field.

| Cause | Meaning |
| --- | --- |
| `lifetime`, `idle`, `pause`, `resource_hold` | Earliest applicable clock, in this tie order |
| `history`, `attempts`, `claim_budget` | History exhausted, no further attempts, or insufficient remaining history for a live claim |
| `tenant_history` | Owner settlement or renewal exhausted tenant history |
| `legacy` | Historical immediate deadline without enough evidence to identify the original limit |

At equal times a clock takes precedence over a newly exhausted counter.
For simultaneous counter limits the order is history, attempts, claim
budget, then tenant history. A rejected operation is not an expiry.
The background inventory sampler reads replicated totals under
`djob_job_lifecycle_expired_total{cause="pause"}` and the other fixed
causes. Select one current replica and check sample age and applied index.
Summing members would count the same expiries repeatedly. Scrapes read
only the cached sample. Counts start with format 22, survive primary
purge and can roll back with an older restored snapshot.

Queue and state inventory use independent samples. Check
`djob_queue_probe_success` and `djob_queue_sample_age_seconds` before
interpreting the ready count. A busy database leaves the last valid
sample intact. To avoid competing with another periodic read on every
tick, the queue monitor adds 25 ms to its interval while probes report
busy. It resumes the configured interval on the first non-busy result.
It never waits on the database lock or starts a parallel retry.

## When execution stops

1. Expiry or explicit revocation prevents further actions and lease
   renewal. A stopped owner keeps its last lease for recording an
   authorized result and cleaning up. A grant change cannot revive the run.
2. An unowned run without actions can be cancelled immediately. A stopped
   run with prior actions conservatively becomes `unknown` because
   provider work may continue after a successful submit. A late result
   remains available as evidence. Verify it before resolving the outcome.
3. Verified quiescence allows release. Failed cleanup or an abandoned
   session can block the resource. It remains charged until an operator
   verifies physical safety and resolves the matching resource epoch.
   Resolving a job alone cannot free that resource.
4. Unknown outcomes keep their pending quota and withhold notifications
   to waiting parents. Stopping a parent detaches its outstanding wait.
   It grants no cancellation authority over an independent prerequisite.
   An operator resolves an unknown outcome against the recorded step.

For example, an export submits, records a provider ID and releases its
worker. If its grant expires before the provider responds, djob preserves
the ID, blocks automatic resubmission and leaves the parent waiting.
Check the provider, resolve the child with evidence, then inspect the
parent's completion slot. If the provider cannot establish the outcome,
leave it unknown. Never infer provider cancellation from local expiry.

## Charging and overload

Ordinary launches, controlled launches, trigger batches, event activations
and spawned children pass the same replicated accounting. Batch admission
is atomic. A child inherits the root counter and cannot outlive the parent's
grant as observed at spawn. Completing, detaching or purging a child never
refunds a spawn. Linking a separately launched prerequisite preserves its
own grant. Action, step and attempt counters survive yield, driver release,
restart and leader change. Completion and operator resolution can still
record a final step.

Pending includes ready, running, waiting, paused and unresolved runs.
Running counts owners, including held pauses. Paused includes pending
pause requests. A run can contribute to all three counts. Each held
resource costs one slot. A blocked reservation remains charged after
ownership ends. The dispatcher skips unavailable capacity and the trigger
scheduler defers calendar batches that cannot fit. Only a committed
transition can admit work.

History measures logical retained work. An initial run and each full run
receipt cost 8 KiB apiece plus the payload bytes they carry. The charge
includes repeated copies of input, configuration, checkpoint, action,
event, activation, result, error, handover, callback subject and operation
ID, and dependency data. Action
and inbox records add 1 KiB plus their payload. Attaching or detaching a
reverse link on an existing prerequisite charges the governed parent
1 KiB per update. It leaves the prerequisite's budget and deadlines
unchanged. A completion notification charges its recipient 1 KiB plus
the deposited result or error. See the
[accounting rules](../../../pkg/db/jobs_lifecycle_account.go) and
[payload field list](../../../pkg/db/jobs_receipts.go).

| Observation | Action |
| --- | --- |
| Ingress 429 with a retry hint, or gRPC resource exhaustion with a retry trailer | Back off with jitter. Retry the identical request within a client deadline. No durable receipt was created. |
| Committed `lifecycle_limit` | Inspect tenant usage and the pinned grant. Correct capacity or retire completed history before submitting a fresh request. The old ID retains its rejection. |
| `lifecycle_expired` | Inspect the stopped run and reconcile any external work. Do not retry the action under a fresh identity. |
| `revision_conflict` | Re-read the grant or policy and reassess the change. |
| Full retained history | Finish primary purge and then receipt compaction. Partial cleanup preserves the charge. |

Full receipts survive primary purge by default. Operators can enable
[automatic receipt retention](../../../pkg/scheduler/RECEIPT_RETENTION.md)
with a separate horizon for governed runs. Only completed receipt
compaction frees their retained charges. The SDK exposes temporary
[HTTP retry hints](README.md#handling-http-429) and supports a
[result-only read](README.md#large-terminal-results) when a full record
would exceed the response budget.

Full duplicate envelopes and lease renewals normally incur history
charges. An exact retry returns the prior receipt without another charge.
A matching delivery under a new request ID can still be acknowledged
at capacity or after expiry with a small identity-only receipt. The engine
also uses this receipt if a full copy would leave too little run or tenant
history for the next claim on an unowned active job. It allows for a
resume while paused and a timer wake while waiting or paused with a timer.
This check reserves no capacity. Other work can still consume that space.
Payload conflicts still fail. The original delivery receipt remains intact
until normal compaction.

These limits govern admission. Previously authorized results, final
settlement, lease maintenance, cleanup and dependency notification can
cross a ceiling to drain safely. Exhausted history can make the next
deadline immediate. A rejected admission changes no primary record.
Keep disk headroom for settlement, Raft logs, snapshots, encoding overhead,
audit, rejection receipts, retained identities and tombstones. Logical
history is unsuitable as a filesystem quota. Monitor physical storage
and the existing admission holds independently.

[Authenticated traffic limits](../../../pkg/server/INGRESS.md) apply per
controller, tenant and subject. Cancellation, recovery and callbacks
have independent capacity. Include all reachable members in capacity
planning. Maintain upstream connection and bandwidth controls. Watch
`djob_job_ingress_refused_total`, tenant usage, upcoming deadlines, blocked
resources and unresolved outcomes. Embedded callback hosts must supply
their own admission middleware.

[Delegated operation hints](../handlers/OPERATIONS.md#delegating-an-operation-hint)
use the callback lane. New grants and notifications require ordinary
admission and history capacity. A paused run can queue a hint. Delivery
and observation leave the idle clock unchanged. Revocation can drain
under quota pressure and leaves prior notifications intact.

## Upgrade and recovery

1. Take a verified snapshot. Quiesce generic job mutations, including
   automated dispatch, schedulers and maintenance. Drain or safely
   reconcile live physical sessions before stopping their controllers.
2. Upgrade every controller and recovery tool before allowing any new
   run transitions. If background services cannot be isolated, perform
   a coordinated stop and upgrade. The first replicated v31 job command
   activates database format 24 even on rejection. Ordinary launches,
   renewals, purges and scheduled work can activate it. A replicated
   [pool or maintenance command](../../../pkg/server/RESOURCE_CAPACITY.md)
   activates format 25 (v32), even on rejection or receipt replay. A
   [resource rate change](../../../pkg/server/RESOURCE_RATES.md) likewise
   activates format 26 (v33). A definition containing the reservation
   option or a reservation wait can activate format 27 (v34) on the same
   terms. Upgrade workers before enabling the new mode. This
   preserves the original observation baseline for v31 runs. Update the
   console and strict JSON clients for the additive resource fields. Older binaries must
   stay off activated data. Upgrade independent workers as well for the
   final deadline check after driver setup. Worker v1/v2 message schemas
   are unchanged.
3. Review policies, monitoring and retention before reopening traffic.
   Inspect existing runs for `Legacy`. Old logs replay with their original
   semantics. A legacy run can still wait indefinitely until explicitly
   adopted. A platform operator adopts an active run at revision zero.
   Its clocks start at adoption. Existing step, action and attempt counts
   remain. Accounting charges the current run and subsequent history.
   It does not reconstruct historical byte charges or old spawn trees.
4. Use compatible binaries for restore. Keep the existing recovery hold
   and reconcile outstanding work and physical reservations before
   resuming execution. Inspect deadlines, grant revisions and charges
   after recovery. Restore refuses a missing activated lifecycle bucket.

Existing v28 through v31 log entries replay under their original rules. A
retry of the same request retains its receipt. The upgrade does not refund
old charges, reopen elapsed grants or undo a provider submission. Reconcile
any unresolved external work before issuing a replacement.

A leader checks a bounded page
of the ready index per maintenance tick during its initial pass. For a
stranded v28 run the state machine rechecks the revision, deadline,
unowned ready state and insufficient pinned budget before stopping it.
No ordinary expiry sweep may move a healthy deadline forward. A change
of leadership restarts discovery. An action committed before v29 did
not record driver session loss. Reconcile any such uncertain session
before restarting work. See the [driver contract](../handlers/OPERATIONS.md).

Direct state-machine embeddings must stamp run transitions and final purge
commands with trusted `JobObservedAt`, encode the version returned by
`CommandVersion()` and expose both lifecycle deadline and unfunded-claim
queries to maintenance. The standard Store and controller do this.

## Verification

Run the focused checks from the repository root, followed by the full suite.

```sh
go test -race -count=2 ./pkg/db ./pkg/jobs ./pkg/scheduler ./pkg/store \
  ./pkg/server ./pkg/node ./sdk/go/... -run \
  'Test(OperationCallback|Coordination|HistoricalJobReplay|InteractiveJobInterleavings|OperationNoFirst|OperationSubmit|RemoteWorkerExpired|IndependentWorkerRechecks|CommittedRelease|Lifecycle|Recovery|SessionLoss|OperationSessionLoss|Dispatch|JobMaintenance|JobLifecycle|TriggerLifecycle|JobIngress|JobHandle|Handle|Await|AutomaticReceiptRetention|ReceiptRetention|ProposalReserve|RaftGenericConversation)'
./scripts/test-workspace.sh
```

The tests cover deadline ordering, stale revisions, duplicate delivery,
atomic quota refusal, accounting through purge and compaction, blocked
resource recovery, loss of a Raft leader during pause, expiry without
a worker, driver shutdown, callback pacing, authenticated admission and
operator isolation. The [historical replay fixtures](../../../pkg/db/testdata/replay/README.md)
exercise both full logs and restored snapshots from three earlier writers.
Seeded interleavings check control, ownership, expiry and recovery after
each transition.
