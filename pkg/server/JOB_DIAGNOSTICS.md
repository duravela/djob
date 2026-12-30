# Inspecting persistent jobs

Use `POST /api/jobs/v1/diagnostics` to investigate why a run is waiting,
which clock will stop it, or whether the tenant can afford another claim.
The controller reads the run, current policy, usage, reservations and
claim constraints in a single local database transaction. A read creates
no proposal, receipt, lease or reservation and cannot renew a deadline.

## Requests and pagination

Use HTTPS and a tenant reader, writer or operator credential. A platform
operator can select any one tenant. Every request needs an explicit
`tenant_id`. Only platform operators receive the resource owner's tenant
and run IDs. A tenant can see whether its own run holds a resource and
whether a required device or gateway is busy.

Request a page of up to 16 runs.

```http
POST /api/jobs/v1/diagnostics
Authorization: Bearer <reader-token>
Content-Type: application/json

{"tenant_id":"reports","page_size":8}
```

Omit `page_size` for 16. The controller can return fewer runs to bound
storage reads. It decodes at most 4 MiB of encoded run records per page,
allowing a single larger record so pagination can advance. Pass the
opaque `next_page_token` as `page_token` on the next request. Stop when
the field is absent. The token identifies a position in the tenant's
run index and is scoped to the diagnostics query and platform visibility.
Each page is independently authorized and reads a new snapshot. Runs may
change, appear or disappear between pages. Refresh from the beginning
to include new entries before a saved position.

For one exact run, omit both paging fields.

```json
{"tenant_id":"reports","run_id":"export-42"}
```

Use a single JSON object with lower-case field names and no query
parameters. The [ordinary ingress limits](INGRESS.md) and 128 KiB input
ceiling apply. Each JSON response is limited to 3 MiB. HTTP 400 indicates
invalid input or a token outside its scope. HTTP 404 means this replica
has no available row for the requested tenant or run, including a purged
run. It does not establish that work never started. On HTTP 429 with
`Retry-After`, wait before retrying. For a response budget error, reduce
the page size. A backend without diagnostics support returns HTTP 503.

## Reading a snapshot

The [response model](../db/job_diagnostics.go) includes `tenant_id`,
`observed_at`, `applied_index`, `policy`, `usage` and `runs`. The time
comes from the serving controller, and the index identifies the applied
Raft position of that snapshot. A follower can lag. Timestamps use RFC
3339, durations use integer nanoseconds, and revisions, counters and the
applied index use decimal strings.

Each run reports its pinned definition, execution state, control and
grant revisions, relevant clocks and observed constraints in `gates`.
A run marked `legacy` lacks a lifecycle grant. Do not infer the current
tenant policy applies retroactively. The tenant's `usage.history_bytes`
measures charged logical history. Physical disk consumption also includes
storage overhead, retained receipts and other data.

`deadline_cause` identifies the limiting clock of a live grant or a
recorded expiry cause when available. `lifecycle.expiry_cause` records
the previously committed expiry evidence. A due clock alone cannot prove
that a worker stopped or that a provider cancelled an operation. See
[expiry diagnostics](../../sdk/go/conversation/LIFECYCLES.md#expiry-diagnostics)
for the clock and budget rules.

The response omits execution payloads, checkpoints, action results, driver
configuration, inbox bodies, handover contents, dependency results and
free-text stop reasons. Treat identifiers and wait keys as tenant data.

## Interpreting gates

Several observations can apply at once. A dispatch check is advisory.
The engine checks current conditions again when it commits a claim.

Each resource row includes numeric `capacity`, `in_use` (including
`blocked`), and `blocked` counts, plus the `maintenance` flag. The
`held` flag refers to this run's worker-owned allocation. The `reserved`
flag marks a [detached unit](../../sdk/go/handlers/OPERATIONS.md#worker-independent-reservations)
held by this run without a worker lease. It counts toward `in_use`.
The original run can reattach even under a hold or with no free units.
Only blocked epochs can be resolved manually. A pool may still admit a
claim while some of its units are blocked. The platform resource record
lists the owners and exact epochs for [individual recovery](RESOURCE_CAPACITY.md).
Tenant diagnostics omit peer identities and maintenance reasons.

| Gate | Interpretation |
| --- | --- |
| `ready` | No local claim blocker was identified. Check worker availability, capabilities, release and dispatch health if the run remains queued. |
| `running` | A worker owns the run. Compare its lease and last progress before concluding it stalled. |
| `paused`, `pause_requested` | The run reached a pause checkpoint, or the request is still pending. A previously authorized action can finish. |
| `dependency` | A prerequisite is outstanding. Inspect `dependency_id` within this tenant. |
| `wait_event`, `wait_timer`, `wait_event_or_timer` | Inspect the correlation key or wake time. A wait can legitimately retain a reservation. |
| `timer_due`, `lease_due` | A timer or lease has reached its time on this controller. The snapshot can precede committed wakeup or recovery. |
| `clock_behind` | A recorded transition is ahead of this controller's clock. Check synchronization. |
| `tenant_full`, `group_full` | The corresponding concurrency counter prevents a new claim. |
| `lifecycle_capacity` | The next claim would exceed current tenant lifecycle capacity for running jobs, resources or retained history. |
| `attempts_exhausted`, `claim_budget` | The run lacks another attempt or enough pinned history budget to record a claim. |
| `resource_denied`, `resource_busy`, `gateway_busy` | A grant is missing, another reservation holds the resource, or the backing gateway is occupied. Inspect the resource rows. |
| `resource_maintenance` | A platform hold bars new claims, even on a drained resource. Existing owners can finish. |
| `resource_rate_claim`, `resource_rate_action` | New claims or further authorizations on a held resource must wait for [rate credit](RESOURCE_RATES.md). Next eligibility is advisory. |
| `resource_blocked` | This run has a blocked unit, or a full resource includes blocked units. Each blocked unit requires independent evidence of quiescence. |
| `expired`, `stopped`, `cancelling` | A deadline is due or elapsed, a stop is committed, or cancellation is in progress. Inspect `status`, `lifecycle` and the owner separately. |
| `effect_pending`, `effect_unknown`, `session_lost` | An action is authorized without a recorded outcome, the effect is uncertain, or the session cannot continue safely. Reconcile independently before considering repetition. |
| `unknown`, `terminal` | The run needs outcome reconciliation, or it has a recorded success, failure or cancellation. Check for blocked resources separately. |

For a grant change, use the [audited lifecycle API](../../sdk/go/conversation/LIFECYCLE_API.md)
with the observed grant revision. A stale revision requires a fresh read
and decision. Resolving an unknown outcome and confirming resource
quiescence are separate operator decisions. Diagnostics authorize neither.
