# Persistent interactive jobs

The durable object is a tenant-scoped run. A worker owns an attempt for a
limited time. A client can disappear completely while the job runs or waits.
A controller subject can change while the worker remains the same. A worker
can change while the controller subject remains the same.

For a conventional service or an agent, the caller chooses the next command.
Handlers decide how to interpret it. The engine serializes checkpoint changes,
resource ownership and effect authorization. The driver enforces the binding
and reports what happened at the external system.

| Need | Use | Durable observation |
| --- | --- | --- |
| Reconnect and wait | [Attach, History, Await and AwaitReply](README.md#reconnect-to-any-provisioned-job) | Run, attempt, action and inbox records |
| Suspend work | Pause, AwaitPaused and Resume | Control revision, pause intent and acknowledged checkpoint |
| Follow a long operation | [operation/1](../handlers/OPERATIONS.md) | Submission receipt, provider ID, deadline and observations |
| Coordinate limited resources | SetPhase, JobWait and JobWaitRelease | Pinned requirements, extra constraints and owned resource epochs |
| Delegate | DependOn and Handover | A completion slot and the current controller subject |
| Accept a provider notification | GrantOperationCallback, HintOperation and RevokeOperationCallback | One callback subject, operation ID and grant revision per run |
| Limit cost and duration | [Inspect and manage grants](LIFECYCLE_API.md) | Pinned limits, next deadline, cumulative work and tenant usage |

## Start paused and hand off a report

Assume a pinned export definition using `operation/1` with polling, and an
application-defined parent handler that checks a child's identity and status.
The parent will publish a successful export. Its first claim must wait for
both a known export outcome and a reviewer's resume.

The snippets use `github.com/duravela/djob/sdk/go` as `djob` and its
`conversation` subpackage. Each `conversation.Request` below has a distinct
ID and an explicit timestamp. Persist both before submitting. Reuse them with
the identical tenant, subject and arguments on a lost acknowledgement.

```go
func prepare(ctx context.Context, client *conversation.Client,
    launch, phase, spawn, transfer conversation.Request) error {
    job, err := client.LaunchControlled(ctx, launch, "publish-42", djob.ControlledLaunch{
        DefinitionID: "publish", DefinitionRevision: 3, Paused: true,
    })
    if err != nil { return err } // Paused at revision 1, before the first claim.

    err = job.SetPhase(ctx, phase, 1, djob.JobPhase{
        Name: "publish", Resources: []string{"catalog-writer"},
    })
    if err != nil { return err }

    err = job.DependOn(ctx, spawn, 2, djob.DependencyRequest{
        RunID: "export-42", DefinitionID: "export", DefinitionRevision: 7,
    })
    if err != nil { return err }

    return job.Handover(ctx, transfer, 3, "reports/reviewer", []byte("batch 42"))
}
```

The reviewer authenticates independently. A read may reach a lagging replica.
Check the returned identity and revision before acting. Reusing an old
revision fails even if the run later returns to its former controller.

```go
func review(ctx context.Context, client *conversation.Client,
    resume conversation.Request) ([]byte, error) {
    job, err := client.Attach(ctx, "publish-42")
    if err != nil { return nil, err }
    v, err := job.AwaitPaused(ctx, 4)
    if err != nil { return nil, err }
    if v.Control.Controller != "reports/reviewer" || v.Control.Revision != 4 ||
        v.Dependency == nil || v.Dependency.RunID != "export-42" {
        return nil, fmt.Errorf("review assignment changed")
    }
    if err := job.Resume(ctx, resume, 4); err != nil { return nil, err }
    final, err := job.Await(ctx)
    if err != nil { return nil, err }
    if final.Status != djob.JobSucceeded {
        return nil, fmt.Errorf("publication ended %s", final.Status)
    }
    return final.Result, nil
}
```

The parent can resume before the child finishes. It stays unscheduled until
the completion arrives. If the child finishes first, the paused parent keeps
the outcome until resume. There is no client-side check-then-subscribe race.

## Control and execution fences

| Identity | Checked at | What changes it |
| --- | --- | --- |
| Tenant and run ID | Every read and mutation | A purged run ID cannot be launched again |
| Controller subject and revision | Replicated control change | Controlled launch, pause, resume, phase, dependency, handover, callback grant or revocation |
| Operation callback subject, ID and grant revision | Replicated delivery of an empty reconciliation hint | Grant, replacement, revocation or handover |
| Attempt, owner and lease | Every worker transition | Claim, renewal, expiry or attempt end |
| Step | Checkpoint and action authorization | Committed handler decision |
| Action sequence | Effect completion | New action authorization |
| Resource and channel epochs | Claim, renewal, cleanup and recovery | New owner or explicit resolution of blocked access |

An ordinary launch starts at revision zero under the existing tenant roles.
Pause, resume and phase selection alone leave those roles in effect. Use
`LaunchControlled` for ownership from the start. A tenant writer may also
transfer an ordinary run into controlled operation with `Handover`. This
cannot retract earlier accepted commands or replace an in-flight action.
Use a fresh controlled launch when the first command must be protected.

The controller must be a writer or operator for the tenant. A handover
target is a credential subject of 1–128 visible ASCII bytes. The engine
does not provision credentials or check future availability. Each transfer
replaces up to 64 KiB of application context. Tenant readers can inspect this
data. Keep secrets out of it. Workers get the handler checkpoint and input,
with controller metadata excluded.

Ordinary `Send`, `Signal` and `Cancel` calls are refused on controlled runs.
Use a revision-checked change instead. For example, the following sends a
turn to a controlled `conversation/1` job. Validate the pinned handler and
choose a positive turn before calling it.

```go
func send(ctx context.Context, job *conversation.Handle, req conversation.Request,
    revision, turn uint64, command handlers.ConversationCommand) error {
    if err := command.Validate(); err != nil { return err }
    data, err := json.Marshal(command)
    if err != nil { return err }
    key := handlers.ConversationKey(turn)
    return job.Control(ctx, req, djob.JobControlChange{
        ExpectedRevision: revision,
        Signal: &djob.JobMessage{EventID: key, Key: key, Data: data},
    })
}
```

A signal checks the control revision and preserves it. Delivery and execution
are separate observations. Conflicting bytes for a repeated event ID fail.
An identical request can still return its original acknowledgement after
a transfer. New commands by the former controller are refused.

For a controlled, governed `operation/1` wait, a controller may name one
tenant `operation_hint` subject using `GrantOperationCallback`. The control change
is `{"expected_revision":"1","grant_callback":{"subject":"reports/callback","operation_id":"export-17"}}`.
An authenticated callback adapter uses the resulting grant revision with
[`HintOperation`](../handlers/OPERATIONS.md#delegating-an-operation-hint).
The subject is a name, as for handover. Authentication and the tenant
`operation_hint` role are checked on each delivery. This grant gives no read,
signal, result, cancellation or control authority. To revoke, submit
`{"expected_revision":"2","revoke_callback":true}` using the current
control revision. Grant and revoke increment that revision. Handover
also revokes the grant. Pause and resume preserve the grant revision.

## Pause, cancellation and recovery

`Pause(ctx, req, rev)` fences new actions at commit. A previously authorized
action may start or complete afterward. Observe `AwaitPaused(ctx, rev+1)`
before relying on suspension. The worker records the known result first.
A racing terminal outcome can win before the pause is acknowledged. A
racing quiescent release can commit its wait directly into the paused state.

| State at pause | What persists | Resume or failure |
| --- | --- | --- |
| Unowned ready or waiting | Checkpoint, original wake time and event key | Resume tests queued events, dependency and due time |
| Running without a reservation | Known effects and checkpoint after cleanup | A fresh attempt can claim after resume |
| Detached logical reservation | Original allocation and hold deadline, no worker lease | Resume and a matching wake permit a fresh attempt to reattach. Expiry blocks the retained units |
| Live reserved session | Original worker, driver, lease and quotas | Resume continues the session. Expiry makes the outcome unknown and blocks resources |
| Unconfirmed I/O | Existing authorization and lease | Wait for the result. Uncertainty requires reconciliation |

A paused run still occupies pending capacity and remains visible to release
and recovery checks. A retained session occupies a renewing worker. Timers
continue to age. Incoming signals can queue while paused. Resuming never
resets a deadline, consumes an event by itself or authorizes another action.
The controller's replicated observation determines whether the lease is
still live and the timer is due. A client's timestamp still identifies
the original request. Sending a future timestamp cannot advance the timer,
and a stale one cannot revive an expired lease. Claims recheck a future
wake before allocating resources, including for runs marked ready by an
older controller. A matching inbox event allows an early wake. Neither
check consumes the event. If the controller clock is ahead, the worker
still waits for the original timer on its own clock unless a matching
event arrives first.
Worker shutdown, lease expiry and cleanup failure retain the existing
conservative outcomes.

Cancelling a client context only ends that local wait. Ordinary jobs accept
`Handle.Cancel`. Controlled jobs take `JobControlChange.Cancel` with a
`JobCancellation{Reason: ...}`. This stops the local run. Remote cancellation
uses the separate [operation policy](../handlers/OPERATIONS.md#callbacks-and-cancellation).
If the controller is lost, a tenant or platform operator can use
`JobControlChange.OperatorCancel` with the current revision and a nonempty
reason. The same transaction records the actor and reason in the resolution
log. This path grants no new I/O or resource release permission.

An expired or interrupted effect can remain `unknown`. Resolve the run only
with independent evidence. Resolve blocked resources separately with their
current epoch and proof of quiescence. Never infer remote cancellation,
success or safe repetition from a local timeout.

## Operating limits

A paused session still holds its resources until verified cleanup. A
resource-free pause can survive without a worker. Both have a deadline.
By default the engine allows at most one hour paused and 30 minutes of
continuous resource ownership, even if a worker keeps renewing. For example,
a run holding a bus for 25 minutes when paused has at most five minutes
of that reservation left. Resume preserves the original hold clock.

[Bounded lifecycles](LIFECYCLES.md) cover queued, active, waiting and
paused jobs. The worker's per-attempt decision limit still applies.
Run-level work and history limits survive new attempts. Tenant limits
also cover concurrent claims, pause requests, pending jobs, retained
actions and blocked resources. A handler timeout can fire earlier.
If a provider operation needs time for cancellation or reconciliation,
allow for it inside the grant. Expiry cannot establish what the provider did.

Use the [operator API](LIFECYCLE_API.md) for audited changes and the
[ingress settings](../../../pkg/server/INGRESS.md) for request budgets.
An older run with no grant can still wait indefinitely. Inspect and
adopt it explicitly during rollout.

## Choose a resource boundary

A [pool](../../../pkg/server/RESOURCE_CAPACITY.md) reserves one unit per
attempt. Unknown outcomes and local cancellation after an action keep the
affected pool units blocked until verified quiescence. A maintenance
hold stops new claims while existing owners can continue to drain. Keep
the reservation while a provider operation consumes constrained capacity.

A claim always acquires the complete sorted union of the pinned definition,
group and binding requirements plus current phase resources. A phase can
replace its own extra requirements only at an unowned paused checkpoint
without a retained reservation.
The union is bounded at 32 resources. Both selection and the actual claim
check grants. Revocation or contention cannot leave a partial allocation.

Use `JobWait` when another user could invalidate a device selection or a
remote session. Use `JobWaitRelease` only when the handler can continue
with a new driver. The latter requires a wait key or future timer. The worker
quiesces and closes its driver before proposing the checkpoint. The engine
then releases the entire reservation, ends the attempt and returns its
concurrency slot atomically. Cleanup failure blocks reuse. If a callback
is already queued, the next worker must still claim fresh epochs.

Use [`reserve_on_wait`](../handlers/OPERATIONS.md#worker-independent-reservations)
on a governed `operation/1` definition when a provider operation occupies
a logical unit between short exchanges. The driver closes before the wait.
The next worker must match the same allocation epochs, tenant and run.
It must have a fresh attempt and current grants. This preserves the
resource hold deadline and the original claim charge. Further calls
remain subject to [action rates](../../../pkg/server/RESOURCE_RATES.md).

For a controlled run, a spawned child or a release wait, a handler can
consume one signal and wait again on the same key. Only another queued
signal can wake that wait immediately. Use a fresh key per turn for
ordinary legacy waits. Their original replay semantics can mark a run
ready when its only matching event has just been consumed.

## Dependency and notification contract

`DependOn` links an existing run in the same tenant when only the run ID
is given. Supplying a definition and revision creates the child and links
it in one admission transaction. Quota failure leaves neither change.
A spawned child inherits the current controller at its own revision one
when the parent is controlled. Subsequent transfers and cancellations
are independent. Cancelling a waiting parent detaches its outstanding link.

The parent must be unowned, with no pending action, timer or conflicting
wait. A running handler can first return `JobWaitRelease` with
`WaitKey: djob.DependencyWaitKey`. Link at that checkpoint or before the
first claim. The controller can use a paused launch to avoid a claim race.
One outstanding dependency per parent and eight waiting parents per
prerequisite bound one completion transaction. Cycle checks refuse a walk
beyond 32 existing edges.

A known result, failure or cancellation writes a completion directly to
each waiting parent's slot in the same transaction. An unknown child stays
unresolved until operator resolution. Completion survives child purge and
does not need free inbox capacity. The handler must check the outcome before
acting. Waiting for completion alone imposes no business rule about success.

Keep the child result small. Remote workers allow 1 MiB **combined** for
decision state, action input and result. In this example the child returns
a short export reference that leaves room for the publication checkpoint.
Transfer large exports separately through the authorized driver.

```go
child, err := djob.DecodeJobDependency(view.Event)
if err != nil { return djob.Decision{}, err }
if child.RunID != "export-42" || child.DefinitionID != "export" ||
    child.DefinitionRevision != 7 || child.Status != djob.JobSucceeded {
    return djob.Decision{Kind: djob.JobComplete, Status: djob.JobFailed}, nil
}
return djob.Decision{
    Kind: djob.JobDoAction, Operation: "publish", Input: child.Result,
    State: []byte("publishing"),
}, nil
```

This branch runs once at the dependency checkpoint. Handle the publication
result in the next handler state. The notification uses a reserved empty
event key that ordinary signals cannot supply. Its consumption commits with
the decision. The parent then drops the copied result and error, retaining
the completion metadata until the slot is reused. Generic event history
lists inbox messages. Inspect the dependency through `Interaction`.

## HTTPS and rollout

The new JSON routes use the existing authenticated Jobs HTTP service.
They accept one JSON object, no query parameters, and a 128 KiB request
limit. Revisions use decimal strings. Bytes use base64. Existing Jobs gRPC
methods and worker v1/v2 message schemas are unchanged.

```http
POST /api/jobs/v1/interaction
Content-Type: application/json
Authorization: Bearer <tenant-reader>

{"tenant_id":"reports","run_id":"publish-42"}
```

```http
POST /api/jobs/v1/control
Content-Type: application/json
Authorization: Bearer <tenant-writer>

{"tenant_id":"reports","run_id":"publish-42",
 "command":{"request_id":"pause-42","at":"2026-12-01T10:00:00Z"},
 "change":{"expected_revision":"5","pause":true}}
```

Use a current timestamp for a new command. The mutation response uses
the existing run-reference acknowledgement. The read returns the run ID,
tenant, status, step, resources, ownership presence, control state and
optional parent and dependency. Reads are local and may lag. Requests
share the Jobs receipt namespace. Reuse a request ID exclusively for
one immutable mutation.

Follow the [upgrade and recovery procedure](LIFECYCLES.md#upgrade-and-recovery)
before resuming traffic. The first v31 run command activates format 24,
including ordinary launches and rejected commands that reach the state
machine. The v27 control, v28 lifecycle, v29 recovery and v30 coordination
records remain readable. Pool registration and maintenance can activate
format 25 (v32). Rate policy changes can activate format 26 (v33) and
reservation definitions or waits can activate format 27 (v34). The Jobs
protobuf adds resource fields and platform mutations. Worker protocol
versions are unchanged. Upgrade independent workers to recognize the
reservation option and enforce the final
[submission deadline check](../handlers/OPERATIONS.md#recovery-timers-and-exclusion).

## Executable checks

From the repository root, run the focused integration tests and then the
full workspace. The [HTTPS scenario](../../../pkg/server/job_interaction_test.go),
[release race](../../../pkg/jobs/phase_resources_test.go) and
[child recovery scenario](../../../pkg/jobs/dependency_test.go) exercise
the boundaries above.

```sh
go test -race ./pkg/db ./pkg/jobs ./pkg/server ./sdk/go/... \
  -run 'Test(Lifecycle|JobLifecycle|JobIngress|Interactive|JobHandle|Handle|Await|PhaseRelease|Operation|WorkerDependency|JobDependency|Conversation)'
./scripts/test-workspace.sh
```
