# A conversation with a running job

A meter returns the register to read when you select it. A caller can use that
reply to choose a second command or end the conversation. Another job on the
same bus must wait while the caller decides. The caller can be an agent, an
operator tool or an ordinary Go service.

[Run the example as a test](../../../pkg/server/job_conversation_test.go) from
the repository root. It uses a real controller, the Jobs v1 HTTPS handler and
a simulated gateway.

```sh
go test -race -count=1 -v ./pkg/server -run '^TestConversationClientKeepsGatewayAcrossTurns$'
```

## Configure the job

Use a worker with `handlers.Builtins()` and a driver registered for the binding.
Set the definition's runtime to `steps/v1`, handler to `conversation` and handler
version to `1`. Encode this value as JSON in the definition's input bytes.

```go
handlers.ConversationInput{
    Operations:  []string{"select", "read"},
    MaxActions:  2,
    IdleTimeout: time.Minute,
}
```

The example binding names the shared bus as a required resource. Its driver
understands meter IDs and register names. The supplied static Modbus binding
accepts only configured operations with empty input. The supplied HTTP driver
supports resource-free jobs only.

The definition restricts which operations a caller may select. A tenant writer
can create definitions. The operator's binding and driver must independently
constrain the target, allowed effects and input values. For an ordinary launch, the existing tenant
callback role can send **any** permitted command to a known run in that tenant,
including an early finish. Keep that credential with trusted callers. A
callback cannot read replies. A reader can inspect records and a writer can
also launch, signal and cancel.

For provider notifications on controlled operations, provision a separate
tenant credential with the [`operation_hint` role](../handlers/OPERATIONS.md#delegating-an-operation-hint).
It can only deliver delegated notifications. It cannot send commands, even
to an ordinary job in the same tenant.

## Drive a run

The snippets use `github.com/duravela/djob/sdk/go` as `djob`, its
`conversation` and `handlers` packages, and `fmt`. Use an HTTPS controller
endpoint and a context with a deadline for each call. Save each mutation's unique request ID, timestamp and arguments
before sending. On a lost acknowledgement, retry the identical request.

```go
client, err := conversation.NewClient(endpoint, "alpha", token, nil)
if err != nil {
    return err
}
if err := client.Start(ctx, launchRequest, "session", "meter", 1); err != nil {
    return err
}
return client.Send(ctx, selectRequest, "session", 1, handlers.ConversationCommand{
    Operation: "select", Input: []byte("meter-3"),
})
```

Here `launchRequest` and `selectRequest` are distinct `conversation.Request`
values, each with `ID` and `At`. The client checks the definition and the
controller rechecks its revision at launch. If the definition changes after a
lost acknowledgement, the client can check the original run's pinned revision.

`Send` confirms inbox acceptance. It does not confirm execution. After
reconnecting, use `Status(ctx, "session")` to verify the run and its pinned
definition. When `NextTurn` is 2, inspect turn 1 and decide what to do next.

```go
reply, err := client.Reply(ctx, "session", 1)
if err != nil {
    return err
}
if reply.Status != djob.EffectSucceeded {
    return fmt.Errorf("selection outcome %s", reply.Status)
}
return client.Send(ctx, readRequest, "session", 2, handlers.ConversationCommand{
    Operation: "read", Input: reply.Result,
})
```

The second successful action reaches the configured limit. Read its reply
with `Reply(ctx, "session", 2)` and check the run's terminal status separately.
Sending `handlers.ConversationCommand{Finish: true}` for the next turn closes
early without an action. `Cancel` records cancellation intent. An external
operation may already have taken effect when the cancellation arrives.

## Ordering and recovery

Other languages can use the existing [Jobs v1 API](../../../pkg/proto/jobs/v1/jobs.proto)
through `POST /api/jobs/v1/mutate` and `POST /api/jobs/v1/get`. For `Signal`, set both
`event_id` and `key` to `conversation/1/N` for one-based turn N. Its data bytes
are JSON, for example `{"operation":"select","input":"bWV0ZXItMw=="}`. The
input is base64. The HTTP API base64-encodes the entire event data again and
limits the complete request body to 128 KiB.

| Observation | Meaning |
| --- | --- |
| Two callers submit different commands for one turn | The first committed event wins. Different bytes under the same event ID return HTTP 409. Identical redelivery reuses the event. |
| A later turn arrives first | It waits for its own key. It may remain unconsumed if the run ends. Existing tenant inbox quotas and retention apply. |
| The engine authorizes action N | The same transition consumes event N. `Reply` reads action N, including the operation, input, outcome and returned bytes. |
| A record is missing or still `authorized` | Replica reads can lag. HTTP 404 can also mean no action was created or history was purged. Recheck the run before deciding what happened. |
| A worker loses ownership mid-operation | An unconfirmed action can become `unknown`. Held resources can remain blocked pending explicit recovery. A new turn is unsafe as a substitute for the uncertain action. |

Each wait has its own deadline. The handler checks the worker's decision time,
so a signal accepted before the deadline can still time out during a delay or
restart. An invalid command or elapsed deadline fails the run without another
operation. A held resource occupies a worker across waits. With N successful
actions through the limit, that attempt needs 2N+1 handler decisions. Resource-free
waits yield and can resume on a different worker.

Deploy the handler before launching this definition and retain its version
while runs are outstanding. Existing Jobs v1 events, waits, action records
and receipts carry all state for an ordinary conversation. The optional
[interactive controls](INTERACTIONS.md) include revision-checked handover
and pause, explicit resource phases and durable child completion.
Ordinary launches also receive a [bounded grant](LIFECYCLES.md).
[Upgrade all controllers](LIFECYCLES.md#upgrade-and-recovery) before
resuming workloads.

## Reconnect to any provisioned job

A handle addresses the tenant and run across worker changes. The controller
stores the job's checkpoint, events, attempts and action records. A client
can exit between any two calls. Store the tenant, run ID and outstanding
mutation requests in the caller's own durable state. Authenticate again
when reattaching. Access follows the new credential.

```go
// Launch a request-reply/1 definition whose correlation key is "completion".
job, err := client.Launch(ctx, launchRequest, "report-42", "report", 1)
if err != nil {
    return err
}
submission, err := job.AwaitReply(ctx, 1)
if err != nil {
    return err
}
if submission.Status != djob.EffectSucceeded {
    return fmt.Errorf("submission outcome %s", submission.Status)
}
// An authenticated application may deliver this after receiving a callback.
return job.Signal(ctx, completionRequest, "provider-event-503", "completion", result)
```

A different process can retrieve the final result. A failed, cancelled or
unknown job also ends the wait. Treat an unknown outcome as requiring
reconciliation. Retry a read after transport failure or replica lag. Never
infer a missing effect or launch a replacement from HTTP 404.

```go
job, err := client.Attach(ctx, "report-42")
if err != nil {
    return err
}
final, err := job.AwaitResult(ctx)
if err != nil {
    return err
}
if final.Status != djob.JobSucceeded {
    return fmt.Errorf("run %s ended %s (%s)", job.ID(), final.Status, final.Error)
}
return consume(final.Result)
```

`Status` retrieves a summary. `Inspect` includes checkpoint and result bytes.
By default, `Await` polls summaries every 250 ms and fetches the full terminal record.
`AwaitResult` follows the same polling and identity checks, then retrieves
only the outcome. Both keep the highest step observed during that wait, so a
stale follower cannot replace a resolution with a lower-step `unknown`.
`AwaitReply` waits for one action outcome and returns `ErrNoReply` if the run
ends before authorizing that action. All waits stop on API errors or caller context
cancellation. Only an explicit `Cancel` requests job cancellation. A paused or
waiting run can outlive client deadlines. Its [engine deadline](LIFECYCLE_API.md)
still applies when all clients disconnect.

For history, call `job.History(ctx, conversation.Actions, 16, "")` and pass
each nonempty `NextPageToken` to the next call. Use `conversation.Attempts`
and `conversation.Events` for ownership and inbox records. Each page contains
at most 32 entries. Tokens are scoped to one tenant, run and history kind.
Pages are independent local reads. Only actions have sequence ordering.
Retention and purge apply to these records.

[The end-to-end test](../../../pkg/server/job_handles_test.go) exercises a
dropped wait, reattachment under a reader credential, a callback, terminal
results and paginated history.

## Resumable waiting

To wait across a disconnect, store the last processed cursor alongside the
tenant and run ID. Call `WaitForChange` with an empty cursor for an immediate
observation. Reuse its cursor for subsequent calls, including from another
process or controller in the same cluster. The Jobs API checks current reader
access on every request. Possession of a cursor grants no access.

```go
// savedCursor is empty on the first call. checkAndSave processes the
// observation and records the cursor together in application storage.
job, err := client.Attach(ctx, "report-42")
if err != nil {
    return err
}
for {
    o, err := job.WaitForChange(ctx, savedCursor)
    if err != nil {
        return err // retain savedCursor, including after a lost response
    }
    if !o.Changed {
        continue
    }
    if err := checkAndSave(ctx, o); err != nil {
        return err
    }
    savedCursor = o.Cursor
    if o.Status.Terminal() {
        return nil // unknown still requires reconciliation
    }
}
```

The observation contains the pinned definition identity, execution status,
step, action and attempt counts, pending action status, control and lifecycle
revisions, pause and cancellation flags, timer, deadline and expiry cause.
Use `History`, `Interaction`, `Lifecycle` and `AwaitResult` for details.
One response can cover several transitions, and a change can leave the
handler step unchanged. Even an identical summary can carry a new cursor,
for example after inbox delivery. Before the new database format activates,
unrelated commits can advance the cursor as well. The response describes
state on a replica. It makes no promise of one notification per event or
exactly-once processing by the caller.

`POST /api/jobs/v1/wait` accepts `tenant_id`, `run_id`, an optional opaque
`cursor` and optional integer `wait_ms`. With a cursor, the controller waits
up to five seconds by default. A quiet timeout returns HTTP 200, the same
cursor and `changed: false`. Use `job.WaitForChangeWithin(ctx, cursor, d)`
for a server wait of 1–5000 whole milliseconds. Set the caller and HTTP
deadlines to allow time for transport. Cancelling the call only releases
the observer. It consumes no job lease or worker slot, renews no grant
and writes no job state.

| Response | Caller action |
| --- | --- |
| 400 | Check the cursor, tenant, run and duration. |
| 404 | Check deployment, replication and retention. Never infer that work was absent. |
| 409 | The recovery history changed. Reconcile against a fresh snapshot before adopting a new cursor. |
| 429 | Apply the [retry guidance](#handling-http-429) for bounded admission. |
| 503 | The replica can be behind the cursor or observation unavailable. Retain the cursor for a later read. |

To use long waits internally for `Await`, `AwaitResult`, `AwaitReply` and
`AwaitPaused`, attach or launch through `client.WithResumableWaits()`.
It returns a copy. Existing handles keep their original behavior.
These helpers keep the cursor only for the current call and fetch the
requested detail when the observation permits it. Use `WaitForChange`
directly to checkpoint cursors across restarts. Upgrade all controllers
first. An error is returned without falling back to polling or replaying
a mutation.

## Large terminal results

The Jobs API budgets 3 MiB of protobuf per record, including metadata. A
1 MiB input, 1 MiB checkpoint and 1 MiB result can each fit individually
while their combined record exceeds that budget. A full read then returns
HTTP 429. Use `AwaitResult` even for jobs without action history.

The controller's `POST /api/jobs/v1/result` JSON read accepts the same
run reference as `/get`. Supply a reader credential for the tenant and
`Content-Type: application/json`. Omit `summary`.

```json
{"reference":{"kind":"RUN","tenant_id":"alpha","id":"report-42"}}
```

The response carries the run reference, ID, pinned definition identity and
handler version, status, step, error and base64 result. Other run fields
have their protobuf defaults. Check status before using the result. A
direct read can see an active run or a lagging replica. The same admission,
authorization, size and retention rules as `/get` apply. Existing full reads
and gRPC messages are unchanged. Upgrade the controller before using this
HTTP endpoint. An older controller can return HTTP 404.

## Handling HTTP 429

Use `errors.As(err, &apiErr)` with `var apiErr *conversation.APIError`.
On HTTP 429, `apiErr.RetryAfter` exposes the controller's positive
`Retry-After` delay in seconds as a Go `time.Duration`. The client does
not retry on its own. A temporary [ingress refusal](../../../pkg/server/INGRESS.md)
creates no durable receipt. Wait at least that duration, add jitter, and
repeat the original request within the caller's deadline. Preserve the
request ID, timestamp, target and payload.

Zero means no usable hint, including missing, invalid or multiple headers.
Do not treat that response as a transient ingress refusal. A committed
quota refusal will replay its original rejection. A response-size refusal
requires a smaller read.
