# Resource pools and maintenance

A resource names a cluster-wide constraint. For example, two independent
gateways may share an upstream service with two concurrent sessions. Give
each gateway its own exclusive channel resource. Add the same two-unit
pool to both bindings. A job needs one unit of each resource in its
effective set, regardless of how many times the ID appeared in its
definition, group, binding or phase.

The controller reserves the entire set in the transaction that admits the
attempt. A failed claim cannot reserve a subset, consume an epoch or charge
the tenant for an owner. Discovery and console reads are advisory. A stale
read never grants permission to use a backend.

## Choosing the boundary

| Constraint | Registration | What limits concurrency |
| --- | --- | --- |
| Physical gateway | Matching `channel_id` and capacity 1 | Existing gateway epoch and the exclusive job reservation |
| Half or full duplex | Capacity 1 | One owner across the conversation |
| Shared service | `duplex: none`, no channel, capacity 2 through 64 | One independently fenced allocation per attempt |
| Ordinary exclusive resource | Capacity 1 | Existing single-owner protocol |

For capacity C, live owners L and unresolved blocks B, the invariant is
**L + B ≤ C**. A hold makes the number of admissible units zero. Otherwise
it is C − L − B, subject to grants, lifecycle limits, other required
resources, tenant and group quotas, leases and clock checks. An elapsed
lease does not create a free unit. The engine requires a committed
transition before reuse.

Capacity limits concurrent reservations. Use [durable rates](RESOURCE_RATES.md)
to bound claim and action frequency separately. Neither provides queue
ordering or cross-cluster exclusion. A backend must
honor its own fencing and idempotency contract. Pooled epochs identify
independent owners. Treating every lower epoch as stale would fence live
peers when a new claim arrives. The supplied HTTP driver still requires a
resource-free run. Use a resource-aware integration with a defined recovery
contract for constrained services.

Each worker-owned allocation binds tenant, run, attempt and worker identity
to an epoch and lease. Epochs increase on new acquisition, survive resizing and
never wrap. Renewal or release of one owner cannot change another owner's
lease. A blocked unit remains charged to its governed tenant until recovery.
Each resource stores at most 64 current allocations. Mutation receipts omit
the other pool owners. Existing request receipts and operator audit records
remain durable. The slot bound does not cap total disk consumption.

## Hold, drain and reopen

Use the **Resources** section of the management console with a platform
operator identity, or use Jobs v1 over gRPC or HTTP. The examples below
show HTTP request bodies. Use a fresh request ID and current UTC timestamp
for each decision. Retry an ambiguous acknowledgement with the exact same
body. Global resource operations omit the tenant ID.

Send `POST /api/jobs/v1/mutate` to register a pool.

```json
{
  "command": {"request_id": "exports-create", "at": "2026-12-30T12:00:00Z"},
  "put_resource": {"expected_revision": "0", "spec": {"id": "exports", "duplex": "none", "capacity": 2}}
}
```

Give each participating tenant a grant using `put_grant` with the tenant
ID and resource ID. Include `exports` in the job's resource set. A grant
does not allocate a slot. The authoritative check happens at claim time.

Read the resource with `POST /api/jobs/v1/get`.

```json
{"reference": {"kind": "RESOURCE", "id": "exports"}}
```

Inspect `resource.allocations` for current owners, reservations and blocks, including
the exact epoch for each. `resource.epoch` is the highest issued epoch.
The summary state is `available` when empty, `owned` for a pool with live or
reserved units or a worker-owned singleton, `reserved` for a detached
singleton and `blocked` when every remaining allocation is blocked. A blocked
pool can still have spare capacity. An empty resource can remain held.
Exclusive resources retain their original flat owner fields. Resource
lists have a 1 MiB protobuf page budget. Follow the continuation token
even on a short page.

Use **Place maintenance hold** with the observed revision and a reason, or
send this mutation.

```json
{
  "command": {"request_id": "exports-hold", "at": "2026-12-30T12:05:00Z"},
  "set_maintenance": {"resource_id": "exports", "expected_revision": "1", "hold": true, "reason": "Replace the export service"}
}
```

A committed hold stops new claims across tenants, including acquisitions
and claims by legacy workers on a linked channel. It permits existing
owners to renew, perform actions and finish under their original limits.
It survives restart and leader changes until explicitly removed. Observe
the hold and verify every allocation has drained before taking the backend
offline. For a linked gateway also verify the channel and legacy owner.
An empty allocation table alone cannot establish physical quiescence.

The legacy dispatcher skips held gateways before opening or reusing an
owner. Queued runs keep their place while other gateways can progress.
A hold racing discovery still fences the acquisition or claim at commit.
Existing attempts can drain and expired owners still require recovery.
Reopening makes queued work eligible on a later scan.

The hold and resource configuration share a revision. Claims, renewals and
recovery use allocation identity and do not increment that revision.
A resize requires zero live and zero blocked allocations. Use `put_resource`
with the observed revision and the full new specification. The hold stays
in place and the revision advances. A gateway association cannot be
changed. Refresh before reopening if the configuration changed.

Choose **Reopen resource** or send a mutation with an explicit false
value for `hold`. This example assumes no intervening resize.

```json
{
  "command": {"request_id": "exports-reopen", "at": "2026-12-30T12:30:00Z"},
  "set_maintenance": {"resource_id": "exports", "expected_revision": "2", "hold": false, "reason": "Service verified"}
}
```

A hold can be applied as recovery work while new work admission is
suspended. Reopening requires normal admission. The response records
`held` or `reopened` and the resulting revision. Look up the
`RESOLUTION` by request ID for the actor, reason, time, operation and
resource revision. Replaying a receipt returns the original decision
without changing current state. On a revision conflict, re-read and
review the current resource before making a new decision.

## Handling uncertainty

An ordinary wait retains its allocation, including during a pause. A
quiescent release wait explicitly gives up the entire set. Resumption then
requires a new claim. If a provider's unfinished operation consumes the
constrained capacity, keep `release_on_wait` false. Use release waits
only when the released capacity is safe for another caller to consume.

For [worker-independent reservations](../../sdk/go/handlers/OPERATIONS.md#worker-independent-reservations),
count every detached unit in L. Each `reserved` allocation keeps its tenant,
run, epoch and prior attempt ID with no owner or lease. It cannot be
resized away or resolved manually. An eligible fresh attempt for the same
run can drain it during maintenance without using another unit. The
continuous hold clock and tenant resource charge remain active across
waits, pauses and restarts. On uncertainty, the blocking and recovery
rules below also apply to logical singletons in this mode.

An expired owner or an unknown outcome keeps its pooled unit blocked,
even if the local driver reported quiescence. Local cancellation after
an action also retains the unit. The job can be `cancelled` while its
provider is still working. A handler reporting provider-confirmed
cancellation without local cancellation intent can release a quiescent
unit normally. Established capacity-one
cleanup rules are unchanged. Resolving the job's outcome, recovering a
blocked epoch and reopening admission are three separate decisions.
An operator who verified that allocation 7 has stopped can use **Confirm
quiescence for epoch 7** or send the following mutation.

```json
{
  "command": {"request_id": "exports-clear-7", "at": "2026-12-30T12:40:00Z"},
  "resolve_resource": {"resource_id": "exports", "expected_epoch": "7", "quiescent": true, "reason": "Provider confirmed session 7 closed"}
}
```

Do not attest quiescence based on a timeout or lost acknowledgement.
The controller accepts only the selected blocked epoch. It frees that
unit and its charge, preserving every peer and any maintenance hold.
A pooled recovery acknowledges `resolved` and the selected epoch. A
stale epoch cannot release a replacement owner. Recovery never replays
the external action. A run with a blocked reservation remains protected
from purge.

## Upgrade and verification

Follow the [coordinated rollout](../../sdk/go/conversation/LIFECYCLES.md#upgrade-and-recovery).
Upgrade every controller and recovery tool before enabling pools or holds.
Update the console and strict JSON readers for the additive
[Jobs schema](../proto/jobs/v1/jobs.proto). A replicated capacity request
above one or a maintenance command activates command v32 and database
format 25, including a rejected proposal or receipt replay. Ordinary
stamped run commands still use v31. Older binaries cannot operate on
activated data. Restoring a pre-upgrade backup requires independent
reconciliation of subsequent external work.

The [database tests](../db/job_capacity_test.go) cover atomic claims,
limits, blocked charges, independent clocks and recovery. The
[worker burst](../jobs/resource_pool_test.go) races twelve workers for two
units. The [CLI cluster test](../../test/integration/cli/resource_capacity_test.go)
drains two Modbus conversations under a hold, kills the leader, replays
the hold receipt, reopens and checks all replicas after the old member rejoins.

```sh
go test -race -count=1 ./pkg/db ./pkg/jobs ./pkg/server ./pkg/store ./test/integration/cli \
  -run 'ResourcePool|ResourceMaintenance|MaintenanceValidation|PoolVersion|RemoteWorkersRetainIndependentPool|HistoricalJobReplay'
```
