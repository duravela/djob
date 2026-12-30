# Jobs API admission

Each controller limits ordinary traffic before a job query or mutation reaches
the backend. HTTP, the JSON gateway and gRPC share the same budgets. Each
authorized call must fit all applicable scopes at once.

| Scope | Requests per second | Input bytes per second | Concurrent calls |
| --- | ---: | ---: | ---: |
| Member (`global`) | 1,024 | 32 MiB | 128 |
| Tenant (`tenant`) | 256 | 8 MiB | 32 |
| Credential subject (`subject`) | 128 | 4 MiB | 16 |

Token buckets start full, hold one second of traffic and refill continuously.
The concurrency limit covers the admitted service operation. A refusal at
one scope consumes no tokens from the others. The tenant comes from the
authorized target. A global operation uses only the member and subject
budgets. The subject key combines credential scope and audit identity.
Rotating a token or reconnecting through another transport preserves the
budget. A platform operator uses one subject budget across tenants.

The regular controller measures JSON input including chunked bodies and
the uncompressed gRPC payload, with the encoded protobuf size as a floor.
The existing 128 KiB body ceiling still applies. Inventory reads count
query bytes and membership writes reserve their full 8 KiB body allowance
before a quorum probe. The budget excludes headers and response bytes.

## Cancellation and recovery

Ordinary traffic includes launches, user signals, reads, pauses and grant
extensions. Three further classes each have independent limits at every
scope. Each receives one eighth of each configured rate and concurrency
limit, rounded down with minima of one call, one request per second and
128 KiB per second.

- Writer cancellation stops an abandoned run.
- Operator recovery covers cancellation, lifecycle revocation, resolution,
  purge, compaction and worker administration that reduces capacity.
- The callback lane serves ordinary signals from the `callback` role and
  delegated notifications from the separate `operation_hint` role. Both
  require a tenant. Only the latter can call the operation hint endpoint.

For example, the default member can admit up to 128 ordinary calls and 16
in each reserved class at the same time. Worker lease renewals, result
recording, expiry maintenance and cleanup use internal paths independent
of these public budgets. Every durable operation still passes the existing
admission, authorization and ownership checks. A reserved slot cannot
override a clock or storage safety hold.

A temporary refusal returns HTTP 429 with `Retry-After: 1` or gRPC
`ResourceExhausted` with a `retry-after` trailer. It writes no receipt.
Wait at least that long, add jitter, and retry the original immutable
request with the same ID. Bound retries by a client deadline. A durable
quota rejection may also return 429 but carries no ingress retry hint.
Replaying its receipt preserves the rejection. Monitor
`djob_job_ingress_refused_total` by `kind` on each member.

## Resumable reads

`POST /api/jobs/v1/wait` requires Jobs reader access. Start with
`{"tenant_id":"reports","run_id":"report-42"}` for an immediate ordinary
read. On the next request include the returned `cursor` and optionally
`wait_ms` (1–5000, default 5000). A resumed read checks access again
before returning an observation. See the [Go example and response codes](../../sdk/go/conversation/README.md#resumable-waiting).

Every request spends ordinary request and byte tokens. A resumed wait
also occupies a slot at each scope until it returns. Each scope allows
four times its configured ordinary concurrency, capped at 4,096. The
defaults are 512 per member, 128 per tenant and 64 per subject. The
store separately bounds simultaneous registrations at 4,096. Each read,
including the read after a wakeup, has to fit ordinary concurrency. A
sleeping caller holds no read transaction or ordinary call slot. Watch
`djob_job_waits_active` and ordinary ingress refusals. A full table or a
burst of simultaneous wakeups can produce HTTP 429 with a retry hint.
Cancellation, recovery and [operation hints](../../sdk/go/handlers/OPERATIONS.md#delegating-an-operation-hint)
retain their separate budgets.

Waiters are local and disposable. The controller registers before it
reads and rereads committed state after a wakeup or timeout. A cursor
identifies a tenant, run, recovery cluster and observed revision. Its
checksum catches accidental reuse and grants no access. A replica can
lag the leader. A timeout describes only what that replica observed.
Retain the last processed cursor across disconnects. Use history for
individual records because a single observation can cover several writes.

Before format 24 activates, a read uses the replica's applied index, so
unrelated commits may also appear as changes. Activation fixes a common
baseline for existing runs. Subsequent relevant run writes persist one
8-byte index per run alongside the change. Purge removes that key.
Ordinary lease renewals do not wake observers. Waiting itself writes
nothing to the log or database and never extends a lifecycle grant.

The built-in server uses the Raft cluster ID. Standalone HTTP backends
can embed `*store.Store` for `ObserveJob` and `WatchJob` and implement
`JobObservationClusterID() uint64`. Supply a stable, nonzero value shared
by all members and change it when restoring a divergent history. Without
this support the endpoint returns HTTP 503. Existing Jobs calls still work.

## Configuration and deployment

The controller accepts `--jobs-ingress-{global,tenant,subject}-{requests,bytes,concurrent}`
and `--jobs-ingress-keys`. For example, these flags reduce the per-tenant
rates and simultaneous work.

```sh
--jobs-ingress-tenant-requests=160 \
--jobs-ingress-tenant-bytes=6291456 \
--jobs-ingress-tenant-concurrent=20
```

Start embedded controllers with `server.DefaultJobIngressConfig()`, change
the desired fields and assign it to `server.Config.JobIngress`. An entirely
empty configuration selects the defaults. For a standalone service use
`server.NewJobsServiceWithIngress` and wrap the HTTP gateway with
`server.JobsHTTPHandler`. Standalone gRPC services charge protobuf size and
must set their own receive limit.

Each class stores up to 4,096 tenants and 4,096 subjects by default.
At capacity, a new identity waits until a slot is idle and fully replenished.
In-flight identities cannot be evicted. Limits and counters reset on member
restart. Budget across all reachable members when planning capacity.
Replicated job lifecycle and tenant quotas apply separately across the cluster.

These controls cover authenticated Jobs traffic including interactive and
lifecycle requests, worker administration and membership. Console sessions,
OIDC logout and the worker transport have separate controls. Protect the
network edge independently with connection, request and bandwidth limits
and upstream DDoS mitigation. Authentication, TLS and request parsing can
consume resources before the service resolves an authorized tenant.


The controller also keeps 8 MiB of the existing 32 MiB pending proposal
budget available for settlement, leases and recovery. The 8 MiB limit on
an individual encoded proposal still applies. These limits cover pending
proposal data, excluding transient encoding buffers and Raft-owned copies.

The standalone [callback helper](../jobs/http.go) is hosted by the
embedding application. Its authenticator and 2 MiB body limit apply
independently. Install request, byte and concurrency admission there as
well. Its callback delivery still has to pass replicated job checks.
