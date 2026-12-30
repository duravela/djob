# Operating persistent jobs

Choose a tenant and open **Run diagnostics**. Enter an exact run ID, select a row or follow **Run diagnostics** from an existing run. A link such as `/#/diagnostics?tenant=reports&id=export-42` contains identifiers only. The console checks the current credential on every read. A reader or writer can investigate a run without obtaining operator permissions.

## Finding a run that needs attention

Each page describes one local controller snapshot. Check the source, observation time and applied index before acting. A replica can lag. **Refresh** reads the page again. The console does not poll, maintain a worker connection or advance a grant.

The capacity panel covers the entire tenant's governed runs. Compare active owners, pending and paused runs, reserved resources, action counts and charged history with the current ceilings. Paused and pending counts can overlap. **Usage & limits** covers additional admission, configuration and retained-data counters. Logical history charges do not measure free disk space.

The table reads up to 16 runs at a time in storage order, then sorts and filters that page. It never loads an entire tenant in the background. **Next page** keeps the filter and uses a new snapshot. Empty results on one page say nothing about later pages. The [diagnostics endpoint](../../pkg/server/JOB_DIAGNOSTICS.md) documents the continuation and byte limits.

| Filter | What to check |
| --- | --- |
| Due within 1h | Active grants with a deadline at or before one hour after the observation, including deadlines already due. Compare the limiting clock with any recorded expiry. |
| Paused | Distinguish an outstanding pause request from an acknowledged pause at a checkpoint. Look for an authorized action still in flight. |
| Waiting | A timer, prerequisite or matching inbox event can be the expected next step. A job may legitimately retain a reservation while waiting. |
| No progress for 15m | The last recorded progress is at least 15 minutes old. This is a display threshold. A scheduled wait may be healthy. Heartbeats alone do not prove progress. |
| Contention | Inspect group concurrency, tenant ceilings, historical charges, resource grants, reservations and the backing gateway. |
| Unresolved | Inspect unknown outcomes, uncertain actions and blocked resources. Check which job held the reservation before taking action. |
| Legacy | The run has no lifecycle grant. Current tenant limits do not retroactively grant it a deadline. |

## Explaining a delay

The run view lists all [observed constraints](../../pkg/server/JOB_DIAGNOSTICS.md#interpreting-gates), the execution owner, attempt, lease, control revision, waits, dependencies and resources. A tenant sees its own reservation and whether a required resource is busy. Only a platform operator sees another reservation's tenant and run identifiers.

For example, an export can wait with no worker assigned while another tenant uses the device. A callback can make the export ready. If the device is still occupied, the run now shows **Resource occupied**. After release it may show **Ready for dispatch**. Check eligible worker registrations and the worker release if the job remains ready. The observation cannot promise a successful claim. Only a committed claim authorizes use of the resource.

## Reviewing a grant change

| Operation | Authority | Result |
| --- | --- | --- |
| Renew grant | Tenant or platform operator | Adds whole seconds to the existing grant expiry. Both the current policy and the pinned grant must permit the extension. |
| Revoke grant | Tenant or platform operator | Requests a durable stop. A worker can still be closing its driver or recording an authorized result. Check status and reservations separately. |
| Adopt lifecycle | Platform operator | Applies the current policy to an active legacy run at revision zero. Clocks start at adoption and existing work counters remain. |

1. Check the run ID, grant revision and effective deadline. This revision is independent of the control revision, attempt and step.
2. Enter an audit reason and choose **Review request**. Review the tenant, run, exact revision and change before confirming. The controller checks eligibility again at commit.
3. For an uncertain result, keep the review and **Retry same request**. The console reuses the saved request ID, timestamp and body. A rejected stale revision requires a new observation and decision.
4. After confirmation select **Inspect lifecycle audit**. To find the audit later, enter its request ID in **Lifecycle audit** in the same tenant. Check the operator, time, reason, operation and resulting revision.

For a paused export with a 24-hour grant and a one-hour pause limit, a successful extension can leave its effective stop time unchanged. Renewal cannot reset pause, idle, resource-hold or work budgets. A child cannot extend its parent's authority. The console offers no policy replacement. See the [lifecycle API](../../sdk/go/conversation/LIFECYCLE_API.md) for precise eligibility rules.

## Reconciling an uncertain effect

Open **Review unresolved outcome** to inspect the retained run and action history. An authorized operator can use **Resolve unknown outcome** after independently verifying the outcome. The review binds the observed step and requires an attestation. It does not repeat the external action.

A blocked resource still needs a separate platform decision. Open **Resources** and verify physical quiescence before reviewing **Confirm quiescence** against the blocked allocation's own epoch. The latest issued epoch can belong to a different owner. A lost session, elapsed lease, missing row or acknowledged cancellation cannot establish that the device is safe to reuse.

## Draining shared capacity

**In use / capacity** includes blocked units. For planned work choose **Place maintenance hold**, check the revision and record a reason. Refresh the allocations to verify that existing owners have drained. A linked gateway also requires checking its legacy owner. Resize only after every allocation is gone. **Reopen resource** allows new claims for unused units and preserves unresolved blocks. Review each decision separately using its request ID and [audit record](../../pkg/server/RESOURCE_CAPACITY.md).

## Rollout

A `reserved` unit belongs to a run between attempts. It has no worker
lease. Its previous attempt identifies the last holder. It still occupies
capacity. A maintenance hold allows that run to drain. Only an independently
blocked epoch is a recovery target. See [worker-independent reservations](../../sdk/go/handlers/OPERATIONS.md#worker-independent-reservations).

Update all controllers, recovery tools and console instances together. Reading diagnostics does not change the database format. Pool and maintenance commands can activate format 25. [Resource rates](../../pkg/server/RESOURCE_RATES.md) can activate format 26. Reservation definitions and waits can activate format 27. Check both the claim and action eligibility times when a resource has spare capacity. Only platform operators can edit the rate or clear it in Resources. Follow the [coordinated upgrade procedure](../../sdk/go/conversation/LIFECYCLES.md#upgrade-and-recovery).
