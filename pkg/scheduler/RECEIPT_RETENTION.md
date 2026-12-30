# Automatic receipt retention

Primary purge and receipt compaction have separate authorizations. Purge
removes the run and its primary history. Full request receipts can still
hold copies of inputs, checkpoints and action results. Their logical bytes
and actions remain charged until the last compaction batch commits.

The default keeps full receipts until an operator explicitly starts
compaction. To opt in for **all tenants**, set the same controller option
on every prospective leader during a coordinated configuration change.

```sh
djob --data-dir ./state --jobs-receipt-retention=168h
```

Embedded controllers set `Config.JobRetention.ReceiptKeepFor` to a positive
duration. Their backend must implement
[`JobReceiptRetentionBackend`](job_retention.go). Zero disables automatic
starts. Negative durations are invalid. This setting does not enable
primary purge. A deployment needing tenant-specific review should leave
the option at zero and use operator compaction.

## Eligibility and recovery

The leader pages through outstanding lifecycle charges. Both operator
purges and policy purges qualify. The final primary cleanup batch must
carry a trusted controller observation from v29 or later. The interval starts at the
later of that observation and the final batch's command timestamp. An
old API timestamp cannot shorten the interval. The Store stamps purges
automatically. Direct log producers must supply the trusted observation.
Unmanaged legacy runs, purges completed before v29, deletions without a
trusted stamp and configuration receipts retain their explicit process.
Replaying a deletion after an upgrade cannot opt it in.

For example, with a 24-hour primary policy and seven days of receipt
retention, a run finishing Monday at noon is eligible for primary purge
Tuesday at noon. If the last purge batch commits with a controller
observation of Tuesday at 12:05, the earliest automatic start is the
following Tuesday at 12:05. Leader availability, the controller clock,
safety holds and page position can delay processing. Explicit operator
compaction remains available once primary cleanup is complete.

Each leader tick inspects at most `BatchSize` retained deletions (default
16) and can initiate at most that many compactions. A pass has a fixed
upper key so later arrivals cannot postpone wraparound. Already committed
work has a separate page budget. Each command checks the tombstone and
expected step. The existing limit of 128 receipts per batch and 8 MiB
of logical payload applies, including the exception for a single larger
receipt. The operator can inspect `RECEIPT_COMPACTION` for the actor,
reason, times, count and completion. Automatic starts use `djob/retention`.

Changing the interval affects future starts, including earlier eligible
tombstones. Disable initiation on every potential leader to stop new
starts. Commands already proposed can commit and committed compactions
continue across leadership changes, restart or disabling the setting.
Partial progress keeps the entire charge. Final settlement restores
capacity atomically. An earlier refused request stays refused under the
same ID. Admission after recovery needs a fresh request.

Compaction is irreversible. It keeps public acknowledgements, original
request fingerprints, conflict checks and run tombstones. Historical
internal retries receive `receipt_compacted` without payloads or authority.
Run IDs cannot be reused. Disk space, backups, audit records, tombstones
and rejected requests have separate lifetimes.

## Monitoring

The following metrics appear when automatic starts are enabled. Read the
leader's series and check freshness. A pass spans several transactions,
so observations are approximate and precede the corresponding submissions.
Scrapes perform no database scans. No tenant or run identifiers are labels.

| Metric | Last completed local pass |
| --- | --- |
| `djob_job_receipt_retention_retained_runs` | All charged deletions, including pending primary cleanup and protected history |
| `djob_job_receipt_retention_eligible_runs` | Due for initiation |
| `djob_job_receipt_retention_compacting_runs` | Already in progress |
| `djob_job_receipt_retention_last_scan_timestamp_seconds` | Last pass completion time in Unix seconds, zero until the first pass |

A growing backlog with stale scans warrants checking the leader, active
holds and `djob_background_errors_total{worker="job_retention"}`. An
embedded scheduler can use `OnReceiptSweep` to receive the same sample.
The callback runs synchronously and must return promptly.
