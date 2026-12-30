# djob

I started working on djob because one stateful service handled all of our Modbus traffic over MQTT. When that service struggled, every customer felt it. I wanted to spread the work across more machines. The awkward part was deciding which work still had to take turns.

Two workers can talk to two independent gateways at the same time. Give them devices on the same half-duplex bus and they have to share it. Now suppose one worker sends a command and disappears before it records the reply. What should the next worker do?

djob is a distributed job engine written in Go. It keeps track of who owns a run, which resources it has reserved and what the worker has reported. If the device might have acted and the outcome is still unknown, djob can leave the run for explicit resolution. Repeating the command could mean doing the work twice.

**Public preview.** The [engine is source-available](LICENSE) and the [Go SDK is Apache 2.0](sdk/go/LICENSE). I haven’t qualified the engine for general production use. [Deployment limits and licensing](#deployment-limits-and-licensing) are below.

## Try losing a reply

One of my favourite tests makes the controller side of a conversation particularly unreliable. It applies a state change, then reports a timeout to the caller. It does this twice during a single job.

From the repository root, with Go 1.26 or later and access to the module dependencies, run:

```sh
go test ./pkg/jobs -count=1 -v -run '^TestLostActionAcknowledgementsNeverRepeatDriverIO$'
```

Here’s what the [test](pkg/jobs/worker_test.go) checks. These are assertions in the code, so a passing run prints the usual Go test output.

| Operation | Calls | What happened |
| --- | ---: | --- |
| Record permission to start the action | 2 | The first change took effect, but its acknowledgement was lost. |
| Call the driver | **1** | The driver reported success. |
| Record the result | 2 | The first completion took effect, but its acknowledgement was lost too. |

The run ends in `JobSucceeded`. The [worker](pkg/jobs/worker.go) retries the same state command, preserving its request ID and timestamp. It checks that the receipt matches the request ID and command fingerprint. Neither timeout requires another call to the driver.

The distinction I care about is **which reply went missing**. In this test the driver returned a result. If a gateway executes a command and the worker vanishes before recording the result, the controllers have no receipt that can tell them what the gateway did.

The test uses the real state machine, bbolt storage and request receipts. It substitutes a local backend for consensus delivery and a test driver for the device. It exercises a specific retry path. It cannot establish exactly-once execution on a physical device.

## Where the work happens

```mermaid
flowchart TD
    UI["Management console"]
    C["Controllers · scheduling and ownership"]
    R["etcd Raft · command order"]
    B["bbolt · state on each member"]
    W["Independent worker · handlers and drivers"]
    G["Gateway"]
    D["Devices on a shared bus"]
    S["HTTP service"]
    UI -->|"Admin API"| C
    C -->|"Propose state changes"| R
    R -->|"Apply committed commands"| B
    C <-->|"Authenticated gRPC over TLS"| W
    W <-->|"Device commands"| G
    G <-->|"Modbus"| D
    W <-->|"HTTP"| S
```

The [controllers](cmd/djob) schedule runs, select eligible worker releases and record state changes. Raft orders those changes. Each member applies the committed commands to its own bbolt database. The [management console](cmd/djob-console) lets an operator inspect the cluster and workers.

Open [Run diagnostics](internal/console/RUN_DIAGNOSTICS.md) to see why a job is waiting, which clock will stop it and whether a shared resource is occupied. Inspect tenant capacity, review a grant change or follow an unresolved outcome into recovery. Each [diagnostic read](pkg/server/JOB_DIAGNOSTICS.md) uses one bounded snapshot of a replica.

An [independent worker](cmd/djob-worker) connects to a controller. Its **handler** decides what to do next from the recorded state and any event it received. Its **driver** performs the external operation. That separation lets me change how a meter is reached without rewriting the rule for evaluating a reading.

The [example worker](examples/company-worker/README.md) shows this in a few files. The handler asks for a measurement and compares the returned value, `42`, with a maximum of `100`. The meter integration knows how to read the register over Modbus TCP or RTU. The controller needs neither the company’s handler code nor its meter driver.

Jobs can run once, at intervals or on a cron schedule. Controllers also record cancellation and retry decisions. Different worker releases can coexist while older instances drain. For an embedded deployment, the [node example](examples/company-node/README.md) puts custom handlers in a Raft member.

## When an idle bus is still busy

Imagine a conversation that starts by selecting a device, waits for an event, reads a measurement and then finishes. There can be a long pause between selecting the device and reading it. Another job could change the selection during that pause.

In the [shared bus test](pkg/jobs/worker_test.go), two tenants use the same bus. While the first job waits, the fake gateway reports **zero active calls**. The second job still gets `resource_busy`. A separate attempt to acquire the underlying channel gets `channel_busy`. Once the conversation finishes and cleanup succeeds, both the resource and the channel become available.

Holding the reservation costs capacity. It also explains why I care about the duration of a whole conversation when sizing a deployment. Timing the individual requests misses the wait in the middle.

## Let a caller choose the next command

An agent or application can start a `conversation/1` job, select a meter, inspect the reply and choose which register to read. The [Go client](sdk/go/conversation/README.md) addresses each command by run and turn. The worker keeps the gateway reservation while the caller decides. A caller that disconnects can retrieve the first reply by turn number.

The [integration test](pkg/server/job_conversation_test.go) uses the authenticated Jobs API and a simulated gateway. A second tenant tries to use the same bus in the gap between commands. Its job gets the bus after the conversation ends. A separate test races two callers for one turn and counts the requests received by an HTTP service.

```sh
go test -race -count=1 -v ./pkg/server ./pkg/jobs -run '^TestConversation'
```

## Share capacity and drain a service

Two gateways can each require exclusive access while sharing an upstream service with two sessions. Give each binding its own gateway and the same [two-slot pool](pkg/server/RESOURCE_CAPACITY.md). The engine claims the complete set atomically. An uncertain session keeps its unit until an operator verifies that the session stopped.

Place a maintenance hold to stop new claims and let current owners drain. Reopening leaves every outstanding block in place. The [cluster test](test/integration/cli/resource_capacity_test.go) exercises this sequence through leader failure and restart.

## Leave a job running and come back to it

A [persistent handle](sdk/go/conversation/README.md#reconnect-to-any-provisioned-job) identifies a run by tenant and ID. A caller can disconnect, inspect action and event history, request a pause, or wait for the final outcome from another process. A worker can also suspend a parent until another job finishes. The caller decides what to do next. Only a committed authorization lets a driver perform an action.

For example, a service submits an export and receives HTTP 202. The [operation handler](sdk/go/handlers/OPERATIONS.md) records the provider ID. Hours later a callback wakes the job and the driver checks the actual result. A job that protects a selected device keeps its reservation by default. A handler that can safely start a new session can explicitly quiesce and release at a wait.

When an export consumes a provider slot between calls, enable [worker-independent reservations](sdk/go/handlers/OPERATIONS.md#worker-independent-reservations) on a governed `operation/1` job. The worker can exit after closing its driver. A [replacement worker](pkg/server/remote_worker_reservation_test.go) reconciles the original operation under the same logical allocation. The hold clock keeps running. Physical channels retain their existing session rules.

Use [resumable waiting](sdk/go/conversation/README.md#resumable-waiting) to save a cursor, disconnect and check for changes on another controller. Each wait lasts at most five seconds and leaves the job's deadlines intact. For a controlled operation, [delegate a callback](sdk/go/handlers/OPERATIONS.md#delegating-an-operation-hint) to a tenant adapter with the dedicated `operation_hint` role after the provider confirms submission. The adapter can request a status check for that operation. Only the driver can establish its result.

The [three-controller test](pkg/server/job_offline_test.go) disconnects the caller, stops the leader and puts a second tenant on the released resource. Duplicate notifications lead to one reconciliation after the resource becomes available. The returning caller reads the result using its saved cursor.

[Interactive jobs](sdk/go/conversation/INTERACTIONS.md) have a [bounded lifecycle](sdk/go/conversation/LIFECYCLES.md). By default a new run gets 24 hours, with earlier stops after six hours without progress, one hour paused or 30 minutes continuously holding a resource. A worker heartbeat extends none of these clocks. Operators can [inspect, extend eligible grants and revoke work](sdk/go/conversation/LIFECYCLE_API.md). [API admission limits](pkg/server/INGRESS.md) reserve capacity for cancellation and recovery.

Use [AwaitResult](sdk/go/conversation/README.md#large-terminal-results) for large terminal payloads. The SDK exposes temporary [retry hints](sdk/go/conversation/README.md#handling-http-429) without retrying mutations. The dispatcher skips occupied devices and the engine [records why a grant expired](sdk/go/conversation/LIFECYCLES.md#expiry-diagnostics). Full receipts remain available after primary cleanup unless an operator explicitly compacts them or enables [automatic receipt retention](pkg/scheduler/RECEIPT_RETENTION.md).

Set [durable resource rates](pkg/server/RESOURCE_RATES.md) to limit new claims and action authorizations independently across tenants. Each admission spends credit atomically on every required resource. Limits survive restarts and leader changes.

**Upgrade all controllers before resuming job traffic.** Run commands can activate database format 24 (v31). A capacity request above one or a maintenance command can activate format 25 (v32), even on rejection. Rate changes can activate format 26 (v33) on the same terms. A reservation definition or wait can activate format 27 (v34). Upgrade independent workers to recognize the new mode and enforce operation deadlines through driver setup. Ungoverned runs remain outside lifecycle accounting until explicitly adopted. Follow the [rollout sequence](sdk/go/conversation/LIFECYCLES.md#upgrade-and-recovery) before deploying.

## What survives a failure

The action, the job and the resource each have their own state. The first two cases below are the reason I find that useful.

| Failure | What djob records | Consequence |
| --- | --- | --- |
| A write returns `written`, but cleanup cannot establish a quiet period. | The action keeps `EffectSucceeded` and its result. The job becomes `JobUnknown` and the resource becomes `ResourceBlocked`. | The write is still known to have succeeded. Reusing the resource needs a separate decision. |
| A worker loses its lease while a driver ignores cancellation. | The worker waits for the driver to return. In this test, after expiry is applied, the action is `EffectUnknown`, the job is `JobUnknown` and the resource is blocked. | A replacement cannot assume the previous driver stopped when the lease elapsed. |
| An HTTP service accepts a report request, then the backend restarts while the job waits for a callback. | The saved checkpoint and receipt survive. The callback completes the run on its second attempt. | The test observes one outgoing request. Repeating the same callback returns 202. Changing its data while reusing the event ID returns 409. |

Run these cases and the bus example together. The HTTP test needs a local TCP listener.

```sh
go test ./pkg/jobs -count=1 -v -run '^Test(CleanupFailure|LeaseLoss|HTTPConversation|ConversationKeepsExclusiveBus)'
```

### How expiry changes a run

The [expiry code](pkg/db/jobs_execution.go) checks what the attempt held when its ownership expired. An uncertain action here means a pending action that was authorized without a durable result, or one already marked unknown.

```mermaid
flowchart TD
    E["Controller applies lease expiry"]
    U["JobUnknown"]
    X["JobCancelled"]
    Y["JobReady"]
    A["Resolve the run at its expected step"]
    B["Clear each block at its current epoch"]
    E -->|"Held resources or uncertain action"| U
    E -->|"Neither, cancellation requested"| X
    E -->|"Neither, no cancellation"| Y
    U -->|"Record the outcome"| A
    U -->|"If blocked, verify access stopped"| B
```

For an unknown run, `ResolveJob` records a terminal outcome against the expected step. For a blocked resource, `ResolveJobResource` separately requires the matching epoch and confirmation that prior access has stopped. Both record an actor and a reason. Resolving the job alone leaves the resource blocked.

That last check depends on the deployment. The controller can check the epoch and require a declaration of quiescence. It cannot look down a physical bus to verify that an old gateway has stopped transmitting.

## Writing a worker

The [Go SDK](sdk/go/README.md) defines the handler, decision, action and driver contracts. For a job that only computes a result, a handler can finish without opening a driver or reserving a channel.

```sh
go test -race ./examples/company-worker/...
go build -o /tmp/company-worker ./examples/company-worker/cmd/company-worker
/tmp/company-worker --help
```

The [worker setup guide](examples/company-worker/README.md) covers credentials, TLS and channel bindings. The SDK’s [session supervisor](sdk/go/worker/serve.go) can reconnect after transient failures and successful local cleanup. Each connection starts a fresh session. The controller’s durable record determines what work remains.

## Design notes

I wrote two longer accounts of how I arrived at this design.

- [Durable distributed jobs and the design of djob](https://sekaiser.github.io/notes/durable-distributed-jobs.html) follows a command whose reply never makes it back to durable storage.
- [The design decisions behind djob](https://sekaiser.github.io/notes/design-decisions-behind-djob.html) covers shared buses, independent workers, release selection and a worked capacity model.

## Build and test

Use Go 1.26 or later. The root `go.work` connects the SDK and examples for local
development; third-party modules must be downloadable.

```sh
go build ./cmd/djob ./cmd/djob-worker ./cmd/djob-console
./scripts/test-workspace.sh
python3 -m unittest discover -s scripts -p '*_test.py'
python3 scripts/check_provenance.py
./scripts/check-packaging.sh
```

Run an executable with `--help` for its configuration flags. Integration tests
need local TCP listeners. Docker-based scenarios use `./scripts/test-e2e.sh`;
browser workflows use `./scripts/test-console.sh` and
`./scripts/test-console-shared.sh`. See [CI](.github/workflows/test.yml) for their
setup and [CONTRIBUTING.md](CONTRIBUTING.md) for contribution requirements.

The SDK and engine use separate tags (`sdk/go/v...` and `v...`). Availability is
established by published tags and successful module-proxy checks, not by version
requirements in source. Release archives are built with
`./scripts/build-release.sh --version VERSION --output /absolute/new/directory`.

## Deployment limits and licensing

Detailed project documentation is still private. Gateway fencing, Kubernetes storage behaviour and capacity sizing need validation in the target environment. The recorded tests cover specific workloads and failure cases.

The engine is source-available under the [Duravela Internal Business Source
Available License 1.1](LICENSE). It permits internal business use under its terms;
external engine offerings, redistribution and embedding require a separate
commercial agreement. The engine is not open source. See [COMMERCIAL.md](COMMERCIAL.md).

The entire [Go SDK](sdk/go/README.md), including its worker client and protocol
bindings, is separately [Apache 2.0](sdk/go/LICENSE). Engine packages retain their
own terms. Retained upstream portions carry their original grants and notices;
see [THIRD_PARTY_NOTICES.txt](THIRD_PARTY_NOTICES.txt) and [licenses/](licenses/).
Independent legal approval of the custom engine license has not been recorded.
