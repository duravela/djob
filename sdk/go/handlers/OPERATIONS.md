# Durable external operations

Use the `operation/1` handler from `handlers.Builtins()` for a single asynchronous operation, such as a report export. Each driver call occupies a worker only until its reply is recorded. The export can continue for hours between calls. A successful submission records acceptance. The run reaches `succeeded` only after a separate observation confirms the outcome.

## Definition and binding

Pin handler `operation`, version `1`, and a driver binding. Encode `handlers.OperationInput` in the definition input. The following JSON uses nanoseconds and a base64-encoded payload.

```json
{
  "payload": "cnVuIHJlcG9ydA==",
  "timeout_ns": 3600000000000,
  "poll_interval_ns": 30000000000,
  "allow_cancel_signal": false,
  "cancel_on_timeout": false,
  "release_on_wait": false
}
```

This example requests a report with a one-hour deadline and a poll every 30 seconds. Zero or omitted poll interval disables periodic polling. The handler still accepts callback hints and performs a final reconciliation. The worker's individual driver call timeout applies to every action separately.

Map the following semantic actions to fixed, authorized targets in the binding. The handler supplies no URL or credentials. Drivers must restrict lookups and cancellation to operations belonging to the configured principal and run.

| Action | Input | Driver response on a successful exchange |
| --- | --- | --- |
| `submit` | Decoded payload bytes | `{"id":"export-17","status":"pending"}` |
| `poll` | `{"id":"export-17"}` | Current report |
| `reconcile` | Same operation reference | Authoritative report, including after a callback, cancellation or deadline |
| `cancel` | Same operation reference | `{"id":"export-17","status":"pending"}` |

Configure `poll` only for periodic polling and `cancel` only if a cancellation policy is enabled. Both observation actions must be read-only. A pending report carries no result or error. Terminal reports use `succeeded`, `failed` or `cancelled` and may include `result` (base64 bytes) and `error` (text). A successful example is `{"id":"export-17","status":"succeeded","result":"cmVwb3J0"}`. IDs are nonblank UTF-8 strings of at most 256 bytes without NUL, CR, LF or replacement characters.

The supplied resource-free HTTP driver works with endpoints that implement this JSON contract directly. For example, map `submit` to a POST that returns HTTP 202 and the pending receipt, then map `reconcile` to a POST returning the authoritative JSON report. Provide a custom driver if status codes, headers or different payloads need translation or if the provider can accept an operation while returning an HTTP error. Only report `EffectFailed` on submission for a known failure. Report ambiguous delivery as `EffectUnknown`. An unsupported or empty acceptance response cannot safely identify the operation.

## Callbacks and cancellation

Read `Handle.Inspect(ctx)` and decode its `State` into `handlers.OperationState` after the run reaches its wait. The checkpoint contains the provider ID, phase, deadline and whether a remote cancellation has been requested. A provider adapter that already knows the ID can signal before that wait. For an ordinary run, send a hint with a distinct stable event ID for each provider notification.

```go
func notify(ctx context.Context, h *conversation.Handle, req conversation.Request, eventID, operationID string) error {
    return h.Signal(ctx, req, eventID, handlers.OperationKey(operationID), nil)
}
```

Reuse the full request and event identity when retrying a lost acknowledgement. The key correlates the hint with one operation in one tenant and run. The handler ignores callback data and queries the driver for the outcome. Authenticated callback ingress or the Jobs API can deliver the same event. A run with a designated controller accepts ordinary signals only through the current controller and revision.

### Delegating an operation hint

A controller can go offline after delegating one controlled, lifecycle-governed `operation/1` run to a tenant `operation_hint` subject for notifications. The controller must first observe the operation wait. The replicated check matches the provider ID to the successful first `submit` receipt, pinned payload, pending report, checkpoint, key and absolute deadline. An unconfirmed submission, a lost session or an ID supplied solely by a worker or webhook cannot establish a grant. For legacy runs, [adopt a lifecycle](../conversation/LIFECYCLES.md#upgrade-and-recovery) first.

For example, the controller sees revision 1 and provider ID `export-17` on run `report-42`. It submits the first change with a fresh request ID and timestamp.

```go
err := job.GrantOperationCallback(ctx, grantRequest, 1, "export-17", "reports/callback")
```

On success, the grant revision is 2. A reader can inspect `job.Interaction(ctx)` and its `Control.Callback` field. Give the adapter the tenant, run ID, operation ID and grant revision through a trusted channel. Keep tokens out of the run. Configure the adapter with a dedicated credential for the named subject. For example, the following entry belongs in the controller's `credentials` array. Replace the placeholder with a fresh API token on all controllers.

```json
{"tenant_id":"reports","subject":"reports/callback","role":"operation_hint","token":"<replace-with-provider-adapter-token>"}
```

The `operation_hint` role can only deliver delegated hints. The existing `callback` role can signal ordinary jobs and cannot use this endpoint. Keep those credentials separate. Authenticate provider notifications at the adapter and give each notification a stable event ID. The adapter can send a hint without reading the run or attaching a handle.

```go
err := adapter.HintOperation(ctx, notifyRequest, "report-42", "export-17", 2, "provider-event-8")
```

The same request over HTTPS uses the authenticated Jobs service.

```http
POST /api/jobs/v1/operation/hint
Content-Type: application/json
Authorization: Bearer <tenant-operation-hint-token>

{"tenant_id":"reports","run_id":"report-42","operation_id":"export-17",
 "grant_revision":"2","event_id":"provider-event-8",
 "command":{"request_id":"notify-42-8","at":"2026-12-01T10:00:00Z"}}
```

Use a current timestamp on the first attempt. Only the authenticated subject for that tenant, operation and grant revision can deliver. The response acknowledges an `EVENT` reference. Reuse the complete request when retrying a lost response. The inbox deduplicates redelivery by `handlers.OperationHintID(operationID, eventID)` within the run, including across provider retries with new request IDs. A hint carries no payload, outcome, key or cancellation command. Even with remote cancellation enabled, the adapter can trigger only a read-only reconciliation. The original resource requirements, poll floor, callback ingress, inbox quota and lifecycle budgets still apply. A queued hint cannot extend any deadline, prove progress or replace a lost session.

The grant survives pause, resume, controller disconnect and leader changes. While paused, delivery queues the event. Replacing the grant, calling `job.RevokeOperationCallback(ctx, revokeRequest, currentRevision)` or handing over control fences further deliveries under the old revision. Revocation preserves previously committed events and exact retry receipts. New events are refused once cancellation starts, the job terminates or the operation or lifecycle expires. Use polling or a fresh request after delegation if a notification arrives before the grant commits. An earlier committed refusal is immutable.

### Requesting cancellation

Remote cancellation requires an explicit policy. With `allow_cancel_signal`, **every authorized signal sender for the run** can request a remote cancellation. Keep it disabled if those principals should only trigger reads. Send an empty event with the reserved cancellation ID and the ordinary operation key.

```go
func requestCancel(ctx context.Context, h *conversation.Handle, req conversation.Request, id string) error {
    return h.Signal(ctx, req, handlers.OperationCancelID(id), handlers.OperationKey(id), nil)
}
```

The acceptance of this signal records the request in the inbox. The handler authorizes at most one `cancel` action, records that intent in its checkpoint and checks the actual result. A racing completion can still succeed. Calling `Handle.Cancel` stops the local job under the normal cancellation rules and can leave remote work running. Cancelling the context passed to `Handle.Await` stops only the caller's wait.

## Recovery, timers and exclusion

The deadline is the run creation time plus the pinned timeout. Queue time, pauses, restarts, authorization and driver setup all consume that budget. The controller checks the deadline before preparing a driver and again before dispatching `submit`. If it knows submission never started, the run fails without a provider call. The due-time service and worker must run for the deadline to be observed.

The deadline caps the `submit` context and remote worker authority, including heartbeat renewals. Independent Go workers recheck the deadline after opening the driver. Upgrade both controllers and independent workers to enforce these checks throughout dispatch. The v1 and v2 worker messages are unchanged. Drivers must honor context cancellation and report ambiguous delivery as `EffectUnknown`. Expiry alone cannot prove that a provider stopped work or rejected an in-flight submission.

Once acceptance is confirmed, a worker observing the deadline uses the pinned `cancel_on_timeout` policy and reconciliation. These follow-up calls retain their own timeouts, lease and lifecycle limits. Late signals cannot backdate a cancellation or extend the deadline. Within the grant, a confirmed terminal result still wins. A pending final observation or failed reconciliation leaves the run `unknown`.

The handler schedules the earlier of the next poll and the absolute deadline. Driver cleanup consumes part of that interval. If the timer passes during cleanup, the worker commits the earliest valid future wake. A paused run cannot authorize a poll, remote cancellation or reconciliation until resumed. The [engine grant](../conversation/LIFECYCLES.md) remains in force while paused. Its earlier expiry stops further driver actions, including provider cancellation. Set the handler timeout early enough to leave room for provider reconciliation.

For a governed run the controller enforces a minimum observation interval, one second by default. It checks `poll` and `reconcile` against the previous recorded action result, including across release and restart. A callback can wake the run early. The worker retains the event until it can authorize the observation. Timer wakes can be delayed by this floor. Polling a still-pending operation does not reset the idle clock.

The worker's decision limit applies per attempt. If it stops the handler after submission, an explicitly failed submission remains a failure. Otherwise the outcome stays `unknown` until an operator verifies it, even if the last driver response is already stored but the handler has yet to interpret it. Inspect the action receipts as well as the checkpoint. A waiting parent receives no completion until resolution.

A controller can link a prerequisite before the first claim. The handler consumes a successful child completion together with submission authorization. A failed or cancelled prerequisite ends the operation before submission. The submission payload always comes from the pinned definition.

The submission action and its stable key are authorized before the driver runs. Its recorded response survives a restart even if the worker has yet to checkpoint the returned ID. A failed poll or failed cancellation triggers a reconciliation. An uncertain effect, mismatched report or missing acceptance identity stops automatic progress. Inspect action history and reconcile through the existing operator resolution path. The runtime never resubmits an uncertain operation.

### Driver session loss

A successful `submit` receipt establishes acceptance. A driver can also report `SessionLost: true` in the same effect when it cannot safely continue. Starting with command v29, the engine commits that stop with the action outcome. The action retains its reported status, result and error. The run ends as `unknown`, including when the worker fails between recording the result and completing the run. A callback, cancellation or pause cannot authorize another action. No automatic poll, reconciliation or resubmission follows. An embedded driver result over the 1 MiB action limit also forces this stop. The engine omits the oversized payload and records the error. A remote worker must respect its existing transport limit. If a valid result never arrives, the effect remains uncertain.

Inspect the known action evidence and verify the external outcome before resolving the run. The owner can still quiesce and close its driver. Lease expiry without verified cleanup blocks held resources for separate operator recovery. A resource-free run with a known outcome and an intact session can still resume after worker loss. Existing v1 and v2 worker effect messages carry the flag. Earlier stored receipts lack the stop bit, so the upgrade cannot reconstruct past session loss.

### Resource ownership

A resource-free wait returns the worker and ends the attempt. A resource-backed run retains exclusion, its driver session and a renewing worker by default. Enable `release_on_wait` only when the held resource protects the short exchanges and the backend can continue safely without exclusivity. The worker must quiesce and close its driver before releasing the full claim. The next observation requires a new claim and a fresh driver. A cleanup failure preserves uncertainty and blocks unsafe reuse. Drivers responsible for long-lived physical operations must verify quiescence even when a run ends through cancellation or a failure.
