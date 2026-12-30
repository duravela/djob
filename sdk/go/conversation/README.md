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
constrain the target, allowed effects and input values. The existing tenant
callback role can send **any** permitted command to a known run in that tenant,
including an early finish. Keep that credential with trusted callers. A
callback cannot read replies. A reader can inspect records and a writer can
also launch, signal and cancel.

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
and receipts carry all state. No storage migration or wire change is required.
