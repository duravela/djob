package db

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"go.etcd.io/bbolt"
)

func (d *JobDiagnostic) gate(reason string) {
	if !slices.Contains(d.Gates, reason) {
		d.Gates = append(d.Gates, reason)
	}
}

// A due timestamp is an observation at the caller's clock. Only the durable
// lifecycle fields distinguish a committed expiry or revocation from time due.
func (d *JobDiagnostic) explain(tx *bbolt.Tx, tenant *JobTenant, run *JobRun, now time.Time, platform bool) error {
	switch {
	case run.Status == JobUnknown:
		d.gate("unknown")
	case run.Status.Terminal():
		d.gate("terminal")
	default:
		if l := run.Lifecycle; l != nil {
			if l.Stopped {
				d.gate("stopped")
			} else if l.Elapsed || !now.Before(l.Deadline) {
				d.gate("expired")
			}
		}
		if run.OwnerID != "" && !now.Before(run.LeaseUntil) {
			d.gate("lease_due")
		}
		if run.CancelRequested {
			d.gate("cancelling")
		} else if run.Status == JobPaused {
			d.gate("paused")
		} else if d.PauseRequested {
			d.gate("pause_requested")
		}
	}
	if a := run.PendingAction; a != nil && (!run.Status.Terminal() || run.Status == JobUnknown) {
		if a.SessionLost {
			d.gate("session_lost")
		}
		switch a.Status {
		case EffectUnknown:
			d.gate("effect_unknown")
		case EffectAuthorized:
			d.gate("effect_pending")
		}
	}
	switch run.Status {
	case JobWaiting:
		switch {
		case d.DependencyID != "" && d.DependencyStatus == "":
			d.gate("dependency")
		case run.WakeAt.IsZero():
			d.gate("wait_event")
		case !now.Before(run.WakeAt):
			d.gate("timer_due")
		case run.WaitKey != "":
			d.gate("wait_event_or_timer")
		default:
			d.gate("wait_timer")
		}
	case JobReady:
		if err := d.explainClaim(tx, tenant, run, now); err != nil {
			return err
		}
	}
	for _, id := range run.Resources {
		if err := d.observeResource(tx, run, id, now, platform); err != nil {
			return err
		}
	}
	if len(d.Gates) == 0 {
		switch run.Status {
		case JobReady:
			d.gate("ready") // No known local blocker. Worker availability is external.
		case JobRunning:
			d.gate("running")
		default:
			return fmt.Errorf("invalid job status in diagnostics")
		}
	}
	return nil
}

func (d *JobDiagnostic) explainClaim(tx *bbolt.Tx, tenant *JobTenant, run *JobRun, now time.Time) error {
	if now.Before(run.LastTransition) {
		d.gate("clock_behind")
	}
	if !run.WakeAt.IsZero() {
		ready, err := claimWakeReady(tx, run, now)
		if err != nil {
			return err
		}
		if !ready {
			if run.WaitKey == "" {
				d.gate("wait_timer")
			} else {
				d.gate("wait_event_or_timer")
			}
		}
	}
	if l := run.Lifecycle; l != nil && !l.Stopped && !l.Elapsed {
		switch {
		case run.AttemptCount >= l.Policy.MaxAttempts:
			d.gate("attempts_exhausted")
		case exhaustedReadyRun(run):
			d.gate("claim_budget")
		default:
			fits, err := lifecycleDispatchCapacity(tx, run)
			if err != nil {
				return err
			}
			if !fits {
				d.gate("lifecycle_capacity")
			}
		}
	}
	if err := d.checkQuota(tx, jobKey("tenant", tenant.ID), tenant.MaxRunning, "tenant_full"); err != nil {
		return err
	}
	if run.Group != nil {
		maximum, err := jobGroupQuotaMaximum(tx, tenant.ID, run.Group.ID)
		if err != nil {
			return err
		}
		return d.checkQuota(tx, jobKey("group", tenant.ID, run.Group.ID), maximum, "group_full")
	}
	return nil
}

// Run the claim's counter check with a disposable staging list in a read-only
// transaction. This also handles retired groups and zero (unlimited) ceilings.
func (d *JobDiagnostic) checkQuota(tx *bbolt.Tx, key string, maximum uint64, gate string) error {
	err := changeJobCounter(tx, &jobChanges{}, key, true, maximum)
	var denied *CommandRejection
	if errors.As(err, &denied) && denied.Code == "quota_exceeded" {
		d.gate(gate)
		return nil
	}
	return err
}

// Contention matters for the next claim. A waiting or completed run can
// mention a device currently used by somebody else without waiting for it.
func (d *JobDiagnostic) observeResource(tx *bbolt.Tx, run *JobRun, id string, now time.Time, platform bool) error {
	res, err := grantedJobResource(tx, run.TenantID, id)
	r := JobDiagnosticResource{ID: id, Granted: err == nil}
	var denied *CommandRejection
	if errors.As(err, &denied) && denied.Code == "resource_denied" {
		// Revocation cannot establish that an existing owner has quiesced.
		res, err = readRecord[JobResource](tx, jobResourcesBucket, id)
	}
	if err != nil {
		return err
	}
	if res.Spec.ID != id || (res.TenantID == "") != (res.RunID == "") {
		return fmt.Errorf("inconsistent diagnostic resource")
	}
	r.State = res.State
	r.Capacity, r.Maintenance = res.Spec.Capacity, res.Maintenance != nil
	r.ClaimNextAt, r.ActionNextAt = res.ClaimNextAt, res.ActionNextAt
	for _, a := range res.reservations() {
		r.InUse++
		if a.State == ResourceBlocked {
			r.Blocked++
			if a.TenantID == run.TenantID && a.RunID == run.ID {
				d.gate("resource_blocked")
			}
		}
	}
	owner := res.AllocationFor(run)
	r.Held = run.OwnerID != "" && owner != nil && owner.State == ResourceOwned
	reserved := detachedSlot(res, run)
	r.Reserved = reserved >= 0
	if platform {
		r.OwnerTenantID, r.OwnerRunID = res.TenantID, res.RunID
	}
	if res.State == ResourceAvailable && res.Spec.ChannelID != "" {
		ch, err := readRecord[CommunicationChannel](tx, channelsBucket, res.Spec.ChannelID)
		if err != nil {
			return err
		}
		r.GatewayBusy = ch.State != ChannelAvailable || ch.ActiveAttemptID != ""
		if run.Status == JobReady && now.Before(ch.LastTransition) {
			d.gate("clock_behind")
		}
	}
	d.Resources = append(d.Resources, r)
	if r.Held && now.Before(res.ActionNextAt) {
		d.gate("resource_rate_action")
	}
	if run.Status == JobReady {
		switch {
		case !r.Granted:
			d.gate("resource_denied")
		case r.Reserved:
			if now.Before(res.reservations()[reserved].LastTransition) {
				d.gate("clock_behind")
			}
		case r.Maintenance:
			d.gate("resource_maintenance")
		case now.Before(res.ClaimNextAt):
			d.gate("resource_rate_claim")
		case !res.CanClaim() && r.Blocked > 0:
			d.gate("resource_blocked")
		case !res.CanClaim():
			d.gate("resource_busy")
		case r.GatewayBusy:
			d.gate("gateway_busy")
		case now.Before(res.LastTransition) || now.Before(res.MaintenanceChangedAt):
			d.gate("clock_behind")
		}
	}
	return nil
}
