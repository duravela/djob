package db

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"time"

	djob "github.com/duravela/djob/sdk/go"
	"go.etcd.io/bbolt"
)

// Normal work competes for admission. Previously authorized results, release,
// cancellation and recovery must be able to drain even after a limit is lowered.
func (j *JobCommand) RecoveryWork() bool {
	if j.Control != nil {
		v := j.Control.Change
		return (v.Cancel != nil || v.OperatorCancel != nil || v.RevokeCallback) && controlOperationCount(v) == 1
	}
	if j.Lifecycle != nil {
		v := j.Lifecycle.Change
		return v.Revoke && !v.Adopt && v.Extend == 0 && v.Policy == nil
	}
	return j.SetMaintenance != nil && j.SetMaintenance.Hold || j.ExpireLifecycle != nil ||
		j.Cancel != nil || j.CompleteAction != nil || j.Expire != nil || j.Park != nil || j.Yield != nil ||
		j.Resolve != nil || j.ResolveResource != nil || j.Purge != nil || j.CompactReceipts != nil ||
		j.CompactConfigurationReceipts != nil || j.Advance != nil && j.Advance.Kind == JobComplete
}

// Check the transition while writes are still staged. The scheduler index is
// for discovery only. Even a late sweep cannot admit an expired action.
func guardLifecycle(cmd StateCommand, r *JobResult, noChange bool) error {
	if noChange && (r.Event != nil || r.Activation != nil) {
		return nil
	}
	run := r.Run
	j := cmd.Job
	if run == nil || run.Lifecycle == nil || j.RecoveryWork() || j.Lifecycle != nil {
		return nil
	}
	l := run.Lifecycle
	now := lifecycleTime(cmd)
	if l.Stopped || l.Elapsed || !now.Before(l.Deadline) {
		return reject("lifecycle_expired", "execution permission ended")
	}
	if j.Claim != nil && run.AttemptCount > l.Policy.MaxAttempts {
		return reject("lifecycle_limit", "attempt limit reached")
	}
	if a := j.Advance; a != nil {
		if run.Step > l.Policy.MaxSteps || run.ActionCount > l.Policy.MaxActions {
			return reject("lifecycle_limit", "step or action limit reached")
		}
		if a.Kind == JobDoAction && pollAction(run, a.Operation) && now.Before(l.NextPollAt) {
			return reject("poll_too_soon", "observation interval has not elapsed")
		}
	}
	return nil
}

func pollAction(run *JobRun, op string) bool {
	return run.Definition.Handler == "operation" && run.Definition.HandlerVersion == "1" && (op == "poll" || op == "reconcile")
}

func lifecycleProgress(j *JobCommand, old, run *JobRun) bool {
	if j.CompleteAction != nil {
		return run.PendingAction != nil && run.PendingAction.Status == EffectSucceeded && !pollAction(run, run.PendingAction.Operation)
	}
	if a := j.Advance; a != nil && old != nil && a.Kind != JobComplete {
		return a.Kind == JobCheckpoint && !bytes.Equal(old.State, run.State) ||
			a.EventID != "" && run.Definition.Handler != "operation"
	}
	return false
}

// This is the same full run envelope used by lifecycleCharge on claim.
func claimCharge(run *JobRun) uint64 {
	n := 8192 + jobReceiptPayloadBytes(&JobResult{Run: run})
	if run.Reservation == nil && reservesPool(run) {
		n += uint64(len(run.Resources) * 8)
	}
	return n
}

// At exact capacity the claim would immediately lose execution permission.
// Tenant-wide pressure is reversible and must never shorten a pinned grant.
func claimFits(run *JobRun, used, limit uint64) bool {
	return used < limit && claimCharge(run) < limit-used
}

// A redelivery needs an acknowledgement, not another full payload copy
// at the expense of the next claim. Allow for resume on a paused run and
// for a timer wake on a waiting run. These are checks, not reservations.
func duplicateFits(run *JobRun, cost, used, limit uint64, coordinated bool) bool {
	if used >= limit || cost >= limit-used {
		return false
	}
	if !coordinated || run.OwnerID != "" || run.Status.Terminal() {
		return true
	}
	remaining := limit - used - cost
	if run.Status == JobPaused {
		remaining -= min(remaining, claimCharge(run))
	}
	if !run.WakeAt.IsZero() && (run.Status == JobWaiting || run.Status == JobPaused) {
		remaining -= min(remaining, claimCharge(run))
	}
	return claimFits(run, 0, remaining)
}

func exhaustedReadyRun(run *JobRun) bool {
	l := run.Lifecycle
	return l != nil && run.Status == JobReady && run.OwnerID == "" &&
		!l.Elapsed && !l.Stopped && !claimFits(run, l.HistoryBytes, l.Policy.MaxHistoryBytes)
}

func updateDeadlines(l *djob.JobLifecycle, run *JobRun, now time.Time, recovery bool) string {
	if pausePending(run) || run.Status == JobPaused {
		if l.PausedAt.IsZero() {
			l.PausedAt = now
		}
	} else {
		l.PausedAt = time.Time{}
	}
	if (run.OwnerID != "" || run.Reservation != nil) && len(run.Resources) > 0 {
		if l.HeldAt.IsZero() {
			l.HeldAt = now
		}
	} else {
		l.HeldAt = time.Time{}
	}
	deadline, cause := lifecycleClock(l)
	l.Deadline = deadline
	if now.Before(deadline) {
		switch {
		case l.HistoryBytes >= l.Policy.MaxHistoryBytes:
			l.Deadline, cause = now, "history"
		case run.AttemptCount >= l.Policy.MaxAttempts && run.OwnerID == "":
			l.Deadline, cause = now, "attempts"
		case recovery && exhaustedReadyRun(run):
			l.Deadline, cause = now, "claim_budget"
		}
	}
	return cause
}

type lifecycleTree struct{ Count, Limit uint64 }
type retainedLifecycle struct{ Actions, HistoryBytes uint64 }

// Spawn creates one new run and an edge in the same transaction. Charge the
// root, not just the immediate parent. Neither detaching nor purging a child
// refunds a descendant. Linking independent existing work never adopts it.
func chargeDescendant(tx *bbolt.Tx, s *jobChanges, run *JobRun) error {
	parent, err := readRecord[JobRun](tx, jobRunsBucket, jobKey(run.TenantID, run.ParentID))
	if err != nil {
		return err
	}
	l := run.Lifecycle
	l.RootID = parent.ID
	maximum := l.Policy.MaxDescendants
	if p := parent.Lifecycle; p != nil {
		l.RootID = p.RootID
		maximum = min(maximum, p.Policy.MaxDescendants)
		if p.ExpiresAt.Before(l.ExpiresAt) {
			l.ExpiresAt = p.ExpiresAt
		}
	}
	key := jobKey(run.TenantID, l.RootID)
	tree := &lifecycleTree{Limit: maximum}
	if tx.Bucket(jobLifecycleTreeBucket).Get([]byte(key)) != nil {
		tree, err = readRecord[lifecycleTree](tx, jobLifecycleTreeBucket, key)
		if err != nil {
			return err
		}
	}
	if tree.Count >= min(tree.Limit, maximum) {
		return reject("lifecycle_limit", "spawn tree is full")
	}
	tree.Count++
	s.put(jobLifecycleTreeBucket, key, tree)
	return nil
}

// These units are deterministic logical bytes. Record envelopes have fixed
// charges rather than replica-dependent Gob sizes. Charge repeated payloads
// in each full receipt, including renewals, and durable primary history.
func lifecycleCharge(run *JobRun, r *JobResult, created bool) uint64 {
	var n uint64
	if created {
		n += claimCharge(run)
	}
	if r.Run == run || r.Activation != nil && r.Activation.RunID == run.ID {
		n += 8192 + jobReceiptPayloadBytes(r)
		if r.Action != nil {
			n += 1024 + uint64(len(r.Action.Input)+len(r.Action.Result)+len(r.Action.Error))
		}
		if r.Event != nil {
			n += 1024 + uint64(len(r.Event.Key)+len(r.Event.Data))
		}
	} else if !created {
		// A dependency settlement can deposit a result without an inbox event.
		n += 1024
		if run.Dependency != nil {
			n += uint64(len(run.Dependency.Result) + len(run.Dependency.Error))
		}
	}
	return n
}

func lifecycleCounts(run *JobRun) djob.JobLifecycleUsage {
	var u djob.JobLifecycleUsage
	if run == nil || run.Lifecycle == nil {
		return u
	}
	if scheduledJobPending(run) {
		u.Pending = 1
	}
	if run.OwnerID != "" {
		u.Running = 1
	}
	if run.OwnerID != "" || run.Reservation != nil {
		u.HeldResources = uint64(len(run.Resources))
	}
	if !run.Status.Terminal() && (pausePending(run) || run.Status == JobPaused) {
		u.Paused = 1
	}
	u.Actions, u.HistoryBytes = run.ActionCount, run.Lifecycle.HistoryBytes
	return u
}

func changeLifecycleUsage(u *djob.JobLifecycleUsage, before, after djob.JobLifecycleUsage) error {
	for _, v := range []struct {
		ptr       *uint64
		old, next uint64
	}{
		{&u.Pending, before.Pending, after.Pending}, {&u.Paused, before.Paused, after.Paused},
		{&u.Running, before.Running, after.Running}, {&u.HeldResources, before.HeldResources, after.HeldResources},
		{&u.Actions, before.Actions, after.Actions}, {&u.HistoryBytes, before.HistoryBytes, after.HistoryBytes},
	} {
		if *v.ptr < v.old || math.MaxUint64-(*v.ptr-v.old) < v.next {
			return fmt.Errorf("inconsistent lifecycle usage")
		}
		*v.ptr = *v.ptr - v.old + v.next
	}
	return nil
}

func checkLifecycleUsage(p *djob.JobLifecyclePolicy, old, next djob.JobLifecycleUsage, draining bool) error {
	for _, c := range []struct {
		old, next, max uint64
		name           string
	}{
		{old.Running, next.Running, p.MaxRunning, "running jobs"},
		{old.Paused, next.Paused, p.MaxPaused, "paused jobs"},
		{old.Pending, next.Pending, p.MaxPending, "pending jobs"},
		{old.HeldResources, next.HeldResources, p.MaxHeldResources, "held resources"},
		{old.Actions, next.Actions, p.MaxTenantActions, "retained actions"},
		{old.HistoryBytes, next.HistoryBytes, p.MaxTenantHistoryBytes, "retained history"},
	} {
		if !draining && c.next > c.old && c.next > c.max {
			return reject("lifecycle_limit", "tenant limit reached for "+c.name)
		}
	}
	return nil
}

// All staged runs in a job command belong to one tenant. This includes
// scheduled batches, both sides of a dependency and the whole notification
// fanout. Apply net changes once, before writing any primary or index record.
func accountLifecycles(tx *bbolt.Tx, s *jobChanges, cmd StateCommand, r *JobResult) error {
	format := tx.Bucket(metadataBucket).Get(formatKey)[0]
	if format < 21 {
		return nil
	}
	recovery := format >= 22
	coordinated := format >= jobCoordinationFormat
	var expiries expiryCounts
	if cmd.Job.ResolveResource != nil {
		return settleBlockedLifecycle(tx, s, r.Resource.blockedLifecycleKey(cmd.Job.ResolveResource.Epoch))
	}
	if r.ReceiptCompaction != nil && r.ReceiptCompaction.Complete {
		return releaseRetainedLifecycle(tx, s, r.ReceiptCompaction)
	}
	j := cmd.Job
	now := lifecycleTime(cmd)
	var usage *djob.JobLifecycleUsage
	var original djob.JobLifecycleUsage
	var policy *djob.JobLifecyclePolicy
	var err error
	// A distinct request for an already delivered event can issue another
	// full receipt even when the primary event itself requires no write.
	noChange := len(*s) == 0
	if noChange {
		if r.Run != nil && r.Run.Lifecycle != nil {
			s.put(jobRunsBucket, jobKey(r.Run.TenantID, r.Run.ID), r.Run)
		} else if r.Activation != nil {
			key := jobKey(r.Activation.TenantID, r.Activation.RunID)
			if tx.Bucket(jobRunsBucket).Get([]byte(key)) != nil {
				run, err := readRecord[JobRun](tx, jobRunsBucket, key)
				if err != nil {
					return err
				}
				if run.Lifecycle != nil {
					s.put(jobRunsBucket, key, run)
				}
			}
		}
	}
	draining := !noChange && (j.RecoveryWork() || j.Renew != nil || j.Wake != nil)
	// One parent can attach or detach one outstanding dependency. Charge
	// its reverse edge to that parent, regardless of staged write order.
	// Actual child completion deposits still belong to each recipient.
	var edgeCharge uint64
	if coordinated && r.Run != nil {
		for _, w := range *s {
			if w.dependentsOnly {
				edgeCharge += 1024
			}
		}
	}
	for _, w := range *s {
		if !bytes.Equal(w.bucket, jobRunsBucket) || coordinated && w.dependentsOnly {
			continue
		}
		var old, run *JobRun
		if tx.Bucket(jobRunsBucket).Get([]byte(w.key)) != nil {
			old, err = readRecord[JobRun](tx, jobRunsBucket, w.key)
			if err != nil {
				return err
			}
		}
		if !w.remove {
			run = w.value.(*JobRun)
		}
		if old != nil && old.Lifecycle == nil && (run == nil || run.Lifecycle == nil) {
			continue
		}
		tenant := jobTenant(old, run)
		if usage == nil {
			policy, err = lifecyclePolicy(tx, tenant)
			if err != nil {
				return err
			}
			usage, err = lifecycleUsage(tx, tenant)
			if err != nil {
				return err
			}
			original = *usage
		} else if usage.TenantID != tenant {
			return fmt.Errorf("cross-tenant lifecycle change")
		}
		if old != nil && old.Lifecycle != nil && !old.Lifecycle.Stopped && !old.Status.Terminal() {
			s.del(jobLifecycleDueBucket, string(timedKey(old.Lifecycle.Deadline, w.key)))
		}
		if noChange && run != nil && (r.Event != nil || r.Activation != nil || j.Cancel != nil || j.Control != nil) {
			l := run.Lifecycle
			cost := lifecycleCharge(run, r, false)
			if l.Stopped || l.Elapsed || !now.Before(l.Deadline) ||
				!duplicateFits(run, cost, l.HistoryBytes, l.Policy.MaxHistoryBytes, coordinated) ||
				!duplicateFits(run, cost, original.HistoryBytes, policy.MaxTenantHistoryBytes, coordinated) {
				// A verified redelivery is entitled to the same public acknowledgement
				// even when a new full payload copy cannot be admitted. Keep this new
				// envelope's identity and response stable. Never modify earlier receipts.
				c, err := compactReceiptFor(StateResult{RequestID: cmd.RequestID, Job: r})
				if err != nil {
					return err
				}
				if c == nil {
					return fmt.Errorf("missing duplicate receipt identity")
				}
				*r = *c.result().Job
				*s = nil
				return nil
			}
		}
		before := lifecycleCounts(old)
		var after djob.JobLifecycleUsage
		if run == nil {
			// A purge tombstone and full request receipts outlive the primary.
			after.Actions, after.HistoryBytes = before.Actions, before.HistoryBytes
			s.put(jobLifecycleRetainedBucket, w.key, &retainedLifecycle{before.Actions, before.HistoryBytes})
		} else {
			if old == nil {
				run.Lifecycle = newLifecycle(*policy, run, now)
				if run.ParentID != "" {
					if err := chargeDescendant(tx, s, run); err != nil {
						return err
					}
				}
			}
			l := run.Lifecycle
			if l == nil {
				return fmt.Errorf("lost run lifecycle")
			}
			if l.ExpiresAt.Year() > 9999 || l.ExpiresAt.Year() < 1 {
				return reject("invalid", "lifetime outside timestamp range")
			}
			if old != nil && old.Lifecycle != nil && !old.Status.Terminal() && !now.Before(old.Lifecycle.Deadline) {
				// Older proposals can arrive after this settlement. Once we have
				// observed expiry, no out-of-order timestamp can re-open this grant.
				l.Elapsed = true
			}
			if run == r.Run && !l.Elapsed && lifecycleProgress(j, old, run) {
				l.LastProgress = later(l.LastProgress, now)
			}
			if run == r.Run && j.CompleteAction != nil && run.Definition.Handler == "operation" && run.Definition.HandlerVersion == "1" {
				l.NextPollAt = now.Add(l.Policy.MinPollInterval)
			}
			n := lifecycleCharge(run, r, old == nil || old.Lifecycle == nil)
			if run == r.Run {
				n += edgeCharge
			}
			if math.MaxUint64-l.HistoryBytes < n {
				return fmt.Errorf("lifecycle history counter overflow")
			}
			l.HistoryBytes += n
			if !draining && l.HistoryBytes > l.Policy.MaxHistoryBytes {
				return reject("lifecycle_limit", "job history limit reached")
			}
			if recovery {
				if old == nil || old.Lifecycle == nil && run.OwnerID == "" {
					remaining := l.Policy.MaxHistoryBytes
					if run.Status == JobPaused {
						// A paused launch also has to record a resume before claim.
						remaining -= min(remaining, claimCharge(run))
					}
					if !claimFits(run, l.HistoryBytes, remaining) {
						return reject("lifecycle_limit", "pinned history cannot fund a live claim")
					}
				}
				if j.Claim != nil && l.HistoryBytes >= l.Policy.MaxHistoryBytes {
					return reject("lifecycle_limit", "claim would exhaust pinned history")
				}
			}
			var cause string
			if recovery && l.Elapsed && old != nil && old.Lifecycle != nil {
				cause = priorExpiryCause(old)
				if j.ExpireLifecycle != nil && j.ExpireLifecycle.CheckClaimBudget && now.Before(old.Lifecycle.Deadline) {
					cause = "claim_budget"
				}
			}
			if !l.Stopped && !run.Status.Terminal() {
				nextCause := updateDeadlines(l, run, now, recovery)
				if cause == "" {
					cause = nextCause
				}
				// A late owner result may be recorded. It cannot reset a timer
				// that had already elapsed before settlement.
				if l.Elapsed && old != nil && old.Lifecycle != nil && old.Lifecycle.Deadline.Before(l.Deadline) {
					l.Deadline = old.Lifecycle.Deadline
				}
				// Stop further owner renewals at capacity. Settling somebody
				// else's dependency must not revoke this job's independent grant.
				if draining && run == r.Run && run.OwnerID != "" && (original.HistoryBytes >= policy.MaxTenantHistoryBytes || policy.MaxTenantHistoryBytes-original.HistoryBytes <= n) && now.Before(l.Deadline) {
					l.Deadline = now
					if !l.Elapsed {
						cause = "tenant_history"
					}
				}
				if !now.Before(l.Deadline) {
					l.Elapsed = true
				}
				s.index(jobLifecycleDueBucket, string(timedKey(l.Deadline, w.key)), []byte(w.key))
			}
			if recovery && l.ExpiryCause == "" && l.Elapsed && cause != "" &&
				(old == nil || old.Lifecycle == nil || !old.Lifecycle.Stopped) {
				l.ExpiryCause = cause
				expiries.add(cause)
			}
			after = lifecycleCounts(run)
		}
		if err := changeLifecycleUsage(usage, before, after); err != nil {
			return err
		}
	}
	if usage == nil {
		return nil
	}
	// Only the finishing run's abandoned units remain charged. Other
	// blocked units in the same pool already have independent charges.
	if run := r.Run; run != nil && run.Lifecycle != nil && run.OwnerID == "" {
		for _, w := range *s {
			if !bytes.Equal(w.bucket, jobResourcesBucket) || w.remove {
				continue
			}
			resource := w.value.(*JobResource)
			for _, a := range resource.reservations() {
				if a.State != ResourceBlocked || a.TenantID != run.TenantID || a.RunID != run.ID || a.AttemptID != run.LastAttemptID {
					continue
				}
				if usage.HeldResources == math.MaxUint64 {
					return fmt.Errorf("blocked reservation counter overflow")
				}
				usage.HeldResources++
				s.index(jobLifecycleBlockedBucket, resource.blockedLifecycleKey(a.Epoch), []byte(usage.TenantID))
			}
		}
	}
	if err := checkLifecycleUsage(policy, original, *usage, draining); err != nil {
		return err
	}
	s.put(jobLifecycleUsageBucket, usage.TenantID, usage)
	return expiries.stage(tx, s)
}

func jobTenant(old, run *JobRun) string {
	if run != nil {
		return run.TenantID
	}
	return old.TenantID
}

// Keep legacy charges addressable by ID. A valid UTF-8 resource ID
// cannot start with 0xff. The fixed-width epoch also leaves IDs containing
// NULs or other separators unambiguous. Resizing requires an empty resource.
func (r *JobResource) blockedLifecycleKey(epoch uint64) string {
	if r.Spec.Capacity == 1 {
		return r.Spec.ID
	}
	return string(binary.BigEndian.AppendUint64([]byte{0xff}, epoch)) + r.Spec.ID
}

func settleBlockedLifecycle(tx *bbolt.Tx, s *jobChanges, id string) error {
	tenant := tx.Bucket(jobLifecycleBlockedBucket).Get([]byte(id))
	if tenant == nil {
		return nil
	}
	u, err := lifecycleUsage(tx, string(tenant))
	if err != nil {
		return err
	}
	if u.HeldResources == 0 {
		return fmt.Errorf("missing blocked resource charge")
	}
	u.HeldResources--
	s.put(jobLifecycleUsageBucket, u.TenantID, u)
	s.del(jobLifecycleBlockedBucket, id)
	return nil
}

func releaseRetainedLifecycle(tx *bbolt.Tx, s *jobChanges, c *JobReceiptCompaction) error {
	key := jobKey(c.TenantID, c.RunID)
	if tx.Bucket(jobLifecycleRetainedBucket).Get([]byte(key)) == nil {
		return nil
	}
	retained, err := readRecord[retainedLifecycle](tx, jobLifecycleRetainedBucket, key)
	if err != nil {
		return err
	}
	u, err := lifecycleUsage(tx, c.TenantID)
	if err != nil {
		return err
	}
	if err := changeLifecycleUsage(u, djob.JobLifecycleUsage{Actions: retained.Actions, HistoryBytes: retained.HistoryBytes}, djob.JobLifecycleUsage{}); err != nil {
		return err
	}
	s.del(jobLifecycleRetainedBucket, key)
	s.put(jobLifecycleUsageBucket, c.TenantID, u)
	return nil
}
