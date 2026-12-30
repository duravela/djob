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
- A credential scoped to callbacks can deliver completion hints.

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
