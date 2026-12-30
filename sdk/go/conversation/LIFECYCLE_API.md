# Operating bounded job lifecycles

See [lifecycle semantics and rollout](LIFECYCLES.md) for the default budgets and expiry rules.

Use the [Jobs client](README.md) with an HTTPS endpoint, a tenant, and
credentials scoped to the operation. The controller authenticates the
actor. A job controller can pause or hand over a run without acquiring
permission to renew the run's lifetime.

| Operation | Go method | Minimum authority |
| --- | --- | --- |
| Read current policy and tenant usage | `Client.LifecycleSettings` | Tenant reader |
| Inspect one pinned grant and counters | `Handle.Lifecycle` | Tenant reader |
| Set the tenant policy | `Client.SetLifecyclePolicy` | Platform operator |
| Apply a policy to an existing legacy run | `Handle.AdoptLifecycle` | Platform operator |
| Extend a qualifying grant | `Handle.RenewLifecycle` | Tenant operator |
| Revoke a grant | `Handle.RevokeLifecycle` | Tenant operator |
| Read the audit record for an accepted change | `Client.LifecycleAudit` | Tenant operator |

A platform operator can also act within a specified tenant. A tenant
operator cannot raise tenant ceilings or turn a finite run into a
renewable run. Callback, producer, worker and monitoring credentials
have no access to these lifecycle operations.

## Configure an eligible definition

New runs use the [default finite policy](../lifecycle.go) unless a platform
operator has configured a tenant policy. Start from the current policy to
preserve existing limits. The following code uses the `djob` SDK and the
`conversation` package.

```go
func allowExports(ctx context.Context, platform *conversation.Client,
    request conversation.Request) error {
    current, err := platform.LifecycleSettings(ctx)
    if err != nil { return err }
    policy := current.Policy
    policy.Class = "renewable"
    policy.GrantDefinitionID = "monthly-export"
    policy.MaxLifetime = 8 * time.Hour
    policy.MaxIdleTime = 3 * time.Hour
    policy.MaxPauseTime = 30 * time.Minute
    policy.MaxResourceHoldTime = 2 * time.Minute
    policy.MinPollInterval = 10 * time.Second
    return platform.SetLifecyclePolicy(ctx, request, current.Policy.Revision,
        policy, "approved monthly export window")
}
```

The policy is a full replacement. Its revision identifies the version
being replaced. Revision zero identifies the default. The SDK removes
server-managed tenant and revision fields from the replacement after
checking they agree with the request.

Only the named definition can receive an extendible grant. Other definitions
remain finite. For `finite`, leave `GrantDefinitionID` empty. Each launch
pins its individual limits. Changes to live tenant ceilings affect future
admission. To stop an existing grant, revoke it explicitly. A worker
lease renewal never extends the lifecycle grant.

## Inspect, renew and revoke

```go
func extendExport(ctx context.Context, operator *conversation.Client,
    runID string, request conversation.Request) error {
    job, err := operator.Attach(ctx, runID)
    if err != nil { return err }
    view, err := job.Lifecycle(ctx)
    if err != nil { return err }
    if view.Legacy || view.Lifecycle.Stopped || view.Lifecycle.Elapsed || view.Status.Terminal() {
        return fmt.Errorf("run has no active grant")
    }
    grant := view.Lifecycle
    return job.RenewLifecycle(ctx, request, grant.Revision, time.Hour,
        "provider confirmed another hour is required")
}
```

The duration is added to the previous `ExpiresAt`. An extension cannot
put that timestamp more than one permitted lifetime ahead of the
controller's observation time. Both the pinned and current policy must
allow the extension. For the eight-hour example, a one-hour extension
cannot be made during the first hour. A `renewable` run can reach at
most twice its original lifetime. A `continuous` run still needs repeated
explicit grants. A spawned child cannot renew itself beyond its parent's
original grant.

`Deadline` is the earliest active stop time. Extending `ExpiresAt` does
not reset progress, pause or resource hold clocks. A grant cannot revive
an elapsed deadline or reset work and history counters. The grant revision
is independent of the control revision, handler step and worker attempt.

Revoke using `job.RevokeLifecycle(ctx, request, grant.Revision, reason)`.
The acknowledgement confirms a committed stop. An owned run can still
be recording an authorized result or closing a driver. Check the final
status. Treat `unknown` as requiring reconciliation and verify physical
quiescence before resolving a blocked resource. The ordinary admission
budget cannot consume the operator revocation lane.

For a run with `Legacy` set, a platform operator can call
`job.AdoptLifecycle(ctx, request, reason)`. Adoption uses revision zero
and applies the tenant policy. Verify the resulting grant and its
deadline. Existing legacy records keep their prior behavior until
explicit adoption.

## HTTPS contract

All three routes are POST requests under `/api/jobs/v1/` with
`Content-Type: application/json`, a bearer token, one JSON object of at
most 128 KiB and no query parameters. Use lower-case field names.
Durations are integer nanoseconds. Revisions and unsigned counters are
decimal strings. The [Go model](../lifecycle.go) lists every policy field.

| Route | Request | Response |
| --- | --- | --- |
| `lifecycle` | `{"tenant_id":"reports"}` | Current `policy` and `usage` |
| `lifecycle` | `{"tenant_id":"reports","run_id":"export-42"}` | Run status, step, attempts, actions, legacy flag and optional `lifecycle` |
| `lifecycle/change` | Command and one change | Request ID, tenant ID and run ID for a run mutation |
| `lifecycle/audit` | `{"tenant_id":"reports","request_id":"renew-42"}` | Actor, reason, operation, controller time, resulting revision and applicable policy or run details |

Example extension request to `lifecycle/change` after one hour has elapsed
and the operator has observed grant revision one.

```json
{
  "tenant_id": "reports",
  "run_id": "export-42",
  "command": {
    "request_id": "renew-42",
    "at": "2026-12-30T12:00:00Z"
  },
  "change": {
    "expected_revision": "1",
    "reason": "provider confirmed another hour is required",
    "extend_ns": 3600000000000
  }
}
```

Choose exactly one of `extend_ns`, `revoke: true`, `adopt: true` or
`policy`. Setting a policy omits `run_id` and supplies all limits in the
nested policy, omitting server-managed `tenant_id` and `revision` there.
Use the current timestamp for each new request.

Persist the original mutation, request ID, timestamp and actor. Reuse
them unchanged after a lost acknowledgement. The Jobs receipt namespace
is shared across all mutations. A reused ID with different content or a
stale revision returns HTTP 409. Inspect current state before issuing a
new request. An ingress refusal can be retried after the indicated delay.
A replicated policy refusal is durable for its request ID. Reassess
capacity before submitting a fresh request.

Reads can reach a lagging replica. Tenant policy and usage are separate
observations. The committed transition rechecks the applicable limits.
Look up accepted changes with `operator.LifecycleAudit(ctx, request.ID)`.
An unavailable audit record can mean replica lag. It does not establish
that an earlier request failed.
