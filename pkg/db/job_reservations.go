package db

import (
	"bytes"
	"encoding/json"
	"slices"
	"time"

	"github.com/duravela/djob/sdk/go/handlers"
	"go.etcd.io/bbolt"
)

// Only definitions admitted with the reservation contract may detach. Older
// definitions (including scheduled snapshots) retain their original semantics.
func reservesPool(run *JobRun) bool {
	return run.Definition.ReservationProfile && handlers.OperationReserves(*run)
}

func logicalPool(r *JobResource) bool {
	return r.Spec.Capacity >= 1 && r.Spec.Capacity <= MaxJobResourceCapacity &&
		r.Spec.Duplex == "none" && r.Spec.ChannelID == ""
}

// Check the complete, deduplicated template including group and binding
// defaults. Recheck at claim in case a resource has since been reconfigured.
func (t JobTemplate) checkResources(tx *bbolt.Tx, tenant string, at time.Time) error {
	profile := JobRun{TenantID: tenant, Definition: t.Definition, Binding: t.Binding, CreatedAt: at}
	return checkRunResources(tx, &profile, t.Resources)
}

func checkRunResources(tx *bbolt.Tx, run *JobRun, ids []string) error {
	if !run.Definition.ReservationProfile {
		return checkJobGrants(tx, run.TenantID, ids)
	}
	if _, err := handlers.OperationDeadline(*run); err != nil {
		return reject("invalid", err.Error())
	}
	if !reservesPool(run) {
		return checkJobGrants(tx, run.TenantID, ids)
	}
	if len(ids) == 0 {
		return reject("invalid", "worker-free reservations require a logical resource")
	}
	for _, id := range ids {
		resource, err := grantedJobResource(tx, run.TenantID, id)
		if err != nil {
			return err
		}
		if !logicalPool(resource) {
			return reject("invalid", "worker-free reservations require only logical resources")
		}
	}
	return nil
}

// Each epoch belongs to an immutable member of the run's sorted resource set.
// The resource high-water mark can advance during this wait.
func reservationEpoch(run *JobRun, id string) uint64 {
	i, ok := slices.BinarySearch(run.Resources, id)
	if !ok || run.Reservation == nil || len(run.Reservation.Epochs) != len(run.Resources) {
		return 0
	}
	return run.Reservation.Epochs[i]
}

// A detached unit belongs to the run. LastAttemptID identifies the attempt
// which yielded this allocation, but confers no authority to make a call.
func detachedSlot(r *JobResource, run *JobRun) int {
	epoch := reservationEpoch(run, r.Spec.ID)
	if epoch == 0 || !logicalPool(r) || run.OwnerID != "" || run.AttemptID != "" ||
		run.LastAttemptID == "" || run.Reservation.OperationID == "" {
		return -1
	}
	return slices.IndexFunc(r.reservations(), func(a JobResourceAllocation) bool {
		return a.State == ResourceReserved && a.Epoch == epoch && a.TenantID == run.TenantID &&
			a.RunID == run.ID && a.AttemptID == run.LastAttemptID && a.OwnerID == "" && a.LeaseUntil.IsZero()
	})
}

// Controlled by the same transaction as the fresh attempt. No additional unit
// is consumed. A maintenance hold can drain a previously accepted operation.
func attachReservation(r *JobResource, run *JobRun, c ClaimJob, at time.Time) error {
	i := detachedSlot(r, run)
	if i < 0 {
		return reject("stale_owner", "reserved allocation changed")
	}
	slots := r.reservations()
	a := &slots[i]
	if at.Before(a.LastTransition) {
		return reject("stale_time", "claim predates the reservation")
	}
	a.State, a.AttemptID, a.OwnerID, a.LeaseUntil, a.LastTransition = ResourceOwned, c.AttemptID, c.OwnerID, c.LeaseUntil, at
	r.setReservations(slots, at)
	return nil
}

// Transfer every unit and its existing lifecycle charge to the wait. The
// previous worker must already have quiesced and closed its driver. Neither a
// callback nor a worker-generated checkpoint alone can establish acceptance.
func detachReservation(tx *bbolt.Tx, s *jobChanges, before, run *JobRun, at, proposedWake time.Time) error {
	if before.PendingAction == nil || run.Reservation == nil {
		return reject("not_ready", "reservation wait requires an accepted operation")
	}
	id := run.Reservation.OperationID
	report, ok := handlers.OperationReportFor(*before.PendingAction, id)
	if !ok || report.Status != "pending" {
		return reject("effect_uncertain", "reservation wait requires a pending provider report")
	}
	submit, err := readRecord[JobAction](tx, jobActionsBucket, jobActionKey(run.TenantID, run.ID, 1))
	if err != nil {
		return err
	}
	deadline, ok := handlers.AcceptedOperationDeadline(*run, *submit, id)
	var state handlers.OperationState
	// Cleanup may run across the decision deadline. In that case the
	// worker requests the earliest possible timer for final reconciliation.
	late := proposedWake.After(deadline) && !proposedWake.Equal(at.Add(time.Nanosecond))
	if !ok || late || json.Unmarshal(run.State, &state) != nil || state.CancelRequested != run.Reservation.CancelAuthorized {
		return reject("not_ready", "reservation checkpoint does not match the confirmed operation")
	}
	for _, resourceID := range run.Resources {
		r, i, err := ownedJobResource(tx, before, resourceID, at, false)
		if err != nil {
			return err
		}
		slots := r.reservations()
		a := &slots[i]
		a.State, a.OwnerID, a.LeaseUntil, a.LastTransition = ResourceReserved, "", time.Time{}, at
		r.setReservations(slots, at)
		s.put(jobResourcesBucket, resourceID, r)
	}
	return nil
}

// No worker remains to establish quiescence. Expiry, revocation and local
// cancellation must convert the exact detached units into independently
// recoverable blocks. Lifecycle settlement keeps the original tenant charged.
func blockDetachedReservation(tx *bbolt.Tx, s *jobChanges, run *JobRun, observed time.Time) error {
	for _, id := range run.Resources {
		r, err := readRecord[JobResource](tx, jobResourcesBucket, id)
		if err != nil {
			return err
		}
		i := detachedSlot(r, run)
		if i < 0 {
			return reject("stale_owner", "reservation changed before recovery")
		}
		// A cancellation can carry a client timestamp far ahead of the
		// controller. Keep it on the run and out of shared resource clocks.
		r.finishReservation(i, later(r.reservations()[i].LastTransition, observed), false)
		s.put(jobResourcesBucket, id, r)
	}
	run.Reservation = nil
	return nil
}

// Record the identity only from the first accepted submit. A malformed
// response must still be stored for investigation but cannot authorize reuse.
func recordReservationSubmit(run *JobRun, action JobAction) {
	if run.Reservation == nil || action.Sequence != 1 || action.Operation != "submit" {
		return
	}
	var report handlers.OperationReport
	if json.Unmarshal(action.Result, &report) != nil {
		return
	}
	if _, ok := handlers.OperationReportFor(action, report.ID); ok {
		run.Reservation = jobCopy(run.Reservation)
		run.Reservation.OperationID = report.ID
	}
}

// A reattached worker may observe or request cancellation of the accepted
// operation. A new submit, target substitution or another cancellation must
// never be authorized. Worker replies are decisions, not resource authority.
func checkReservationAction(run *JobRun, c AdvanceJob, signal *JobEvent, now time.Time) error {
	r := run.Reservation
	var cfg handlers.OperationInput
	if json.Unmarshal(run.Definition.Input, &cfg) != nil {
		return reject("invalid", "invalid reserved operation contract")
	}
	if run.ActionCount == 0 {
		if c.Operation != "submit" || !bytes.Equal(cfg.Payload, c.Input) {
			return reject("invalid", "first action must submit the pinned operation")
		}
		return nil
	}
	if r.OperationID == "" {
		return reject("effect_uncertain", "provider acceptance has not been established")
	}
	if a := run.PendingAction; a != nil {
		report, ok := handlers.OperationReportFor(*a, r.OperationID)
		reconcileFailure := a.Status == EffectFailed && (a.Operation == "poll" || a.Operation == "cancel") && c.Operation == "reconcile"
		if !reconcileFailure && (!ok || report.Status != "pending") {
			return reject("effect_uncertain", "cannot continue after a terminal or uncertain provider report")
		}
	}
	ref, err := json.Marshal(handlers.OperationRef{ID: r.OperationID})
	if err != nil || !bytes.Equal(c.Input, ref) {
		return reject("invalid", "follow-up action must target the reserved operation")
	}
	switch c.Operation {
	case "reconcile":
	case "poll":
		if cfg.PollInterval == 0 || signal != nil || run.WakeAt.IsZero() {
			return reject("invalid", "poll requires a configured timer")
		}
	case "cancel":
		if r.CancelAuthorized {
			return reject("effect_uncertain", "operation cancellation already authorized")
		}
		requested := cfg.AllowCancelSignal && signal != nil && signal.ID == handlers.OperationCancelID(r.OperationID) && len(signal.Data) == 0
		timedOut := cfg.CancelOnTimeout && !now.Before(run.CreatedAt.Add(cfg.Timeout))
		if !requested && !timedOut {
			return reject("invalid", "remote cancellation requires an authorized signal or timeout")
		}
		run.Reservation = jobCopy(r)
		run.Reservation.CancelAuthorized = true
	default:
		return reject("invalid", "reserved operation cannot be resubmitted")
	}
	return nil
}

// Confirm a terminal result from the live operation's own recorded action.
// A rejected initial submission is the only post-action failure which proves
// there is no remote operation to reconcile.
func reservationSettled(run *JobRun, c AdvanceJob) bool {
	if run.ActionCount == 0 {
		return c.Status == JobFailed || c.Status == JobCancelled
	}
	a := run.PendingAction
	if a == nil || a.Sequence != run.ActionCount || a.AttemptID != run.AttemptID || a.SessionLost {
		return false
	}
	if a.Sequence == 1 && a.Operation == "submit" && a.Status == EffectFailed {
		return c.Status == JobFailed
	}
	report, ok := handlers.OperationReportFor(*a, run.Reservation.OperationID)
	return ok && report.Status == string(c.Status) && bytes.Equal(report.Result, c.Result) && report.Error == c.Error
}
