# Durable resource rate limits

A [capacity](RESOURCE_CAPACITY.md) of two permits two simultaneous owners.
It cannot stop two fast workers from starting hundreds of operations. Set
a rate on the same global resource to bound how often the controller
admits work across tenants, workers and leaders. A resource has no rate
limit until a platform operator sets one.

## Example

Register the `exports` pool and grant it to participating tenants as in
[Resource pools](RESOURCE_CAPACITY.md). Include it in every relevant
binding. To admit two initial claims and then one per second, and three
initial actions and then one per 250 ms, send this platform request to
`POST /api/jobs/v1/mutate`, substituting fresh command metadata.

```json
{
  "command": {"request_id": "exports-rate-1", "at": "2026-12-30T12:01:00Z"},
  "set_rate": {
    "resource_id": "exports",
    "expected_revision": "1",
    "reason": "Upstream export service contract",
    "policy": {
      "claim_interval_ns": "1000000000", "claim_burst": 2,
      "action_interval_ns": "250000000", "action_burst": 3
    }
  }
}
```

The gRPC Jobs mutation and the console Resources view use the same
operation. Omit tenant ID. Specify **all four fields** on every edit.
Intervals are integer nanoseconds from 1 ms through 24 hours, bursts are
integers from 1 through 10,000. Use zero for both fields of a lane to
disable it, all four zeros to clear the policy. Empty policies, partial
pairs, no-op writes, missing reasons and stale revisions fail. Use the
current resource revision, shared with registration and maintenance.
A successful edit advances it and records the authenticated operator,
reason, operation and revision. Inspect the global `RESOLUTION` by request
ID and `RESOURCE` by resource ID. Retry a lost reply with exactly the same
request. The receipt of a rejected request remains rejected on replay.

## Charging and retry

| Event | Claim credit | Action credit |
| --- | --- | --- |
| New generic job claim | One per required resource | None |
| Generic `JobDoAction`, including poll, reconciliation and provider cancellation | None | One per required resource |
| Legacy gateway job claim for a linked resource | One | One for its single exchange |
| Idle gateway acquisition, worker renewal, waiting, completion, cleanup, operator resolution | None | None |

Only enabled lanes charge. The durable decision and all its debits commit
together. A rejected transition spends nothing, leaves no partial claim
and consumes no event, checkpoint or action sequence. An admitted action
spends credit even if its acknowledgement is lost or the driver fails.
There is no refund on release, recovery, resizing or maintenance. Policy
edits apply to subsequent admissions, including actions of existing owners.
An unchanged lane retains its exact schedule. A changed or re-enabled
lane waits for outstanding credit from its previous policy to refill
before granting a fresh burst. Clearing disables enforcement immediately
and retains the old refill time for re-enabling.

For interval I and burst B, track the instant F at which the lane would
be full. On acceptance at controller time t, set F = max(F, t) + I and
the next eligible time to max(t, F − (B − 1) × I). Reject until eligible.
These integer timestamps take constant space. No background refill,
worker-local bucket or leader reset is involved. The first idle burst
is available immediately. With a fixed policy over duration D, at most
B + floor(D / I) admissions fit in that interval.

The proposing controller supplies the replicated time. A backward clock
step can delay eligibility. A fast clock can advance refill relative to
wall time. Maintain synchronized controller clocks. The bound concerns
committed authorizations in controller time. Wire arrival spacing,
driver-internal retries, external traffic outside djob and independent
clusters need their own controls. This does not impose FIFO ordering or
replace ingress quotas, capacity, fencing, leases or idempotency.

The Jobs dispatcher skips known ineligible claims and coalesces wake-ups.
Legacy gateway discovery skips held or throttled channels. A worker
waiting for action credit keeps its lease and rechecks pause, cancellation
and deadlines, including the first submission cutoff. Standard workers
also check for a cleared policy once a second during long deferrals.
An embedded backend without GetJobResource waits for the recorded retry
time or the earlier submission cutoff. The dispatcher rechecks eligibility
after a bounded claim conflict backoff. All existing decision, lifecycle,
hold and poll budgets
still apply. A delay can exhaust a deadline. Use `claim_next_at` and
`action_next_at` to diagnose waits. Another tenant can spend the credit
first. Every transition rechecks eligibility under Raft.

## Deployment and verification

Follow the [coordinated upgrade](../../sdk/go/conversation/LIFECYCLES.md#upgrade-and-recovery).
A replicated rate command uses v33 and activates database format 26 even
on rejection or receipt replay. Upgrade controllers, tools, strict clients
and consoles before enabling it. Keep older binaries off activated data.

The [reference-model tests](../db/job_rate_test.go) cover integer refill,
rollback and reconfiguration. [Worker tests](../jobs/resource_rate_test.go)
cover cancellation and timer wake-ups. The [cluster test](../../test/integration/cli/resource_rate_test.go)
checks shared budgets, leader loss, replay, delayed dispatch and rejoin.
