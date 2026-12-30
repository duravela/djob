package db

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"time"

	"go.etcd.io/bbolt"
)

func changeJobCounter(tx *bbolt.Tx, s *jobChanges, key string, add bool, maximum uint64) error {
	data := tx.Bucket(jobCountersBucket).Get([]byte(key))
	var n uint64
	if data != nil {
		if len(data) != 8 {
			return fmt.Errorf("invalid job quota counter")
		}
		n = binary.BigEndian.Uint64(data)
	}
	if add {
		if n == math.MaxUint64 || (maximum != 0 && n >= maximum) {
			return reject("quota_exceeded", "concurrent job quota reached")
		}
		n++
	} else {
		if n == 0 {
			return fmt.Errorf("job quota counter underflow")
		}
		n--
	}
	s.index(jobCountersBucket, key, binary.BigEndian.AppendUint64(nil, n))
	return nil
}

func changeJobQuotas(tx *bbolt.Tx, s *jobChanges, run *JobRun, add bool) error {
	tenant, err := requireJobTenant(tx, run.TenantID)
	if err != nil {
		return err
	}
	if err := changeJobCounter(tx, s, jobKey("tenant", run.TenantID), add, tenant.MaxRunning); err != nil {
		return err
	}
	if run.Group != nil {
		maximum, err := jobGroupQuotaMaximum(tx, run.TenantID, run.Group.ID)
		if err != nil {
			return err
		}
		return changeJobCounter(tx, s, jobKey("group", run.TenantID, run.Group.ID), add, maximum)
	}
	return nil
}

// An older controller may have marked a paused timer ready based on the
// caller's clock. A fresh claim must still observe a due timer or a real
// inbox event before allocating capacity. This read never consumes the event.
func claimWakeReady(tx *bbolt.Tx, run *JobRun, observed time.Time) (bool, error) {
	if !observed.Before(run.WakeAt) {
		return true, nil
	}
	event, err := nextJobEvent(tx, run)
	return event != nil, err
}

func claimJob(tx *bbolt.Tx, s *jobChanges, cmd StateCommand, c ClaimJob, r *JobResult) error {
	at := cmd.At
	if !validIdentity(c.TenantID) || !validIdentity(c.RunID) || !validIdentity(c.AttemptID) || !validIdentity(c.OwnerID) || !c.LeaseUntil.After(at) || c.LeaseUntil.Sub(at) > time.Hour {
		return reject("invalid", "claim requires tenant, run, fresh attempt and owner identities, and a future lease of at most one hour")
	}
	run, err := readRecord[JobRun](tx, jobRunsBucket, jobKey(c.TenantID, c.RunID))
	if err != nil {
		return err
	}
	before := *run
	if run.Status != JobReady || run.OwnerID != "" || run.CancelRequested || (run.PendingAction != nil && run.PendingAction.SessionLost) {
		return reject("not_ready", "job is not ready to claim")
	}
	if !run.WakeAt.IsZero() && tx.Bucket(metadataBucket).Get(formatKey)[0] >= jobCoordinationFormat {
		ready, err := claimWakeReady(tx, run, lifecycleTime(cmd))
		if err != nil {
			return err
		}
		if !ready {
			return reject("not_ready", "wait needs a matching event or due timer")
		}
	}
	if at.Before(run.LastTransition) {
		return reject("stale_time", "claim predates the run's last transition")
	}
	if run.AttemptCount == math.MaxUint64 {
		return reject("invalid", "attempt counter exhausted")
	}
	if tx.Bucket(jobAttemptsBucket).Get([]byte(jobKey(c.TenantID, c.RunID, c.AttemptID))) != nil {
		return reject("stale_attempt", "attempt identity has already been used")
	}
	if err := checkRunResources(tx, run, run.Resources); err != nil {
		return err
	}
	reserving := reservesPool(run)
	if reserving && run.Lifecycle == nil {
		return reject("invalid", "worker-free reservations require a governed job")
	}
	if run.Reservation != nil && (!reserving || len(run.Reservation.Epochs) != len(run.Resources)) {
		return reject("stale_owner", "reservation does not match the run")
	}
	if reserving && run.Reservation == nil {
		if run.ActionCount != 0 {
			return reject("effect_uncertain", "cannot replace an operation's missing reservation")
		}
		run.Reservation = &JobReservation{Epochs: make([]uint64, len(run.Resources))}
	}
	if err := changeJobQuotas(tx, s, run, true); err != nil {
		return err
	}
	for pos, id := range run.Resources {
		resource, err := readRecord[JobResource](tx, jobResourcesBucket, id)
		if err != nil {
			return err
		}
		if before.Reservation != nil {
			if err := attachReservation(resource, run, c, at); err != nil {
				return err
			}
			s.put(jobResourcesBucket, id, resource)
			continue
		}
		if !resource.hasCapacity() {
			return reject("resource_busy", "a required resource is owned or blocked")
		}
		if resource.Epoch == math.MaxUint64 {
			return reject("invalid", "resource epoch exhausted")
		}
		if at.Before(resource.LastTransition) || at.Before(resource.MaintenanceChangedAt) {
			return reject("stale_time", "claim predates a resource transition")
		}
		if resource.Spec.ChannelID != "" {
			channel, err := readRecord[CommunicationChannel](tx, channelsBucket, resource.Spec.ChannelID)
			if err != nil {
				return err
			}
			if err := checkTime(channel, at); err != nil {
				return err
			}
			if channel.State != ChannelAvailable || channel.ActiveAttemptID != "" {
				return reject("channel_busy", "the gateway authority is owned or blocked")
			}
			if channel.Epoch == math.MaxUint64 {
				return reject("invalid", "gateway epoch exhausted")
			}
			channel.Epoch++
			channel.State, channel.OwnerID, channel.LeaseUntil, channel.LastTransition = ChannelOwned, c.OwnerID, c.LeaseUntil, at
			resource.ChannelEpoch = channel.Epoch
			s.put(channelsBucket, channel.ID, channel)
		}
		if err := resource.takeRate(lifecycleTime(cmd), false); err != nil {
			return err
		}
		resource.Epoch++
		if reserving {
			run.Reservation.Epochs[pos] = resource.Epoch
		}
		resource.setReservations(append(resource.reservations(), JobResourceAllocation{
			Epoch: resource.Epoch, State: ResourceOwned, TenantID: c.TenantID, RunID: c.RunID,
			AttemptID: c.AttemptID, OwnerID: c.OwnerID, ChannelEpoch: resource.ChannelEpoch,
			LeaseUntil: c.LeaseUntil, LastTransition: at,
		}), at)
		s.put(jobResourcesBucket, id, resource)
	}
	run.OwnerID, run.AttemptID, run.LastAttemptID, run.LeaseUntil = c.OwnerID, c.AttemptID, c.AttemptID, c.LeaseUntil
	run.Status, run.LastTransition = JobRunning, at
	run.AttemptCount++
	attempt := &JobAttempt{TenantID: run.TenantID, RunID: run.ID, ID: c.AttemptID, OwnerID: c.OwnerID, Number: run.AttemptCount, Status: JobRunning, StartedAt: at}
	s.put(jobAttemptsBucket, jobKey(run.TenantID, run.ID, attempt.ID), attempt)
	saveJobRun(s, &before, run)
	r.Run = run
	return nil
}

func ownedJob(tx *bbolt.Tx, owner JobOwner, at time.Time) (*JobRun, error) {
	run, err := readRecord[JobRun](tx, jobRunsBucket, jobKey(owner.TenantID, owner.RunID))
	if err != nil {
		return nil, err
	}
	if !validIdentity(owner.OwnerID) || run.OwnerID != owner.OwnerID || run.AttemptID != owner.AttemptID || (run.Status != JobRunning && run.Status != JobWaiting && run.Status != JobPaused) {
		return nil, reject("stale_owner", "job attempt or owner incarnation changed")
	}
	if at.Before(run.LastTransition) {
		return nil, reject("stale_time", "command predates the run's last transition")
	}
	if !at.Before(run.LeaseUntil) {
		return nil, reject("lease_expired", "job lease expired")
	}
	for _, id := range run.Resources {
		resource, _, err := ownedJobResource(tx, run, id, at, false)
		if err != nil {
			return nil, err
		}
		if resource.Spec.ChannelID != "" {
			channel, err := ownedChannel(tx, ChannelOwner{ChannelID: resource.Spec.ChannelID, OwnerID: run.OwnerID, Epoch: resource.ChannelEpoch}, at)
			if err != nil {
				return nil, err
			}
			if channel.State != ChannelOwned || channel.ActiveAttemptID != "" {
				return nil, reject("channel_busy", "gateway is draining or occupied")
			}
		}
	}
	return run, nil
}

func ownedJobResource(tx *bbolt.Tx, run *JobRun, id string, at time.Time, expired bool) (*JobResource, int, error) {
	resource, err := readRecord[JobResource](tx, jobResourcesBucket, id)
	if err != nil {
		return nil, -1, err
	}
	slots := resource.reservations()
	i := reservationIndex(slots, run)
	if i < 0 || (slots[i].State != ResourceOwned && !(expired && slots[i].State == ResourceBlocked)) {
		return nil, -1, reject("stale_owner", "resource allocation changed")
	}
	if run.Reservation != nil && (!logicalPool(resource) || slots[i].Epoch == 0 || reservationEpoch(run, id) != slots[i].Epoch) {
		return nil, -1, reject("stale_owner", "reserved epoch changed")
	}
	if at.Before(slots[i].LastTransition) {
		return nil, -1, reject("stale_time", "command predates a resource transition")
	}
	if !expired && !at.Before(slots[i].LeaseUntil) {
		return nil, -1, reject("lease_expired", "resource lease expired")
	}
	return resource, i, nil
}

func renewJob(tx *bbolt.Tx, s *jobChanges, at time.Time, c RenewJob, r *JobResult) error {
	run, err := ownedJob(tx, c.JobOwner, at)
	if err != nil {
		return err
	}
	if !c.LeaseUntil.After(at) || c.LeaseUntil.Before(run.LeaseUntil) || c.LeaseUntil.Sub(at) > time.Hour {
		return reject("invalid", "renewal must not shorten the lease and must be within one hour")
	}
	before := *run
	for _, id := range run.Resources {
		resource, i, err := ownedJobResource(tx, run, id, at, false)
		if err != nil {
			return err
		}
		slots := resource.reservations()
		slots[i].LeaseUntil, slots[i].LastTransition = c.LeaseUntil, at
		resource.setReservations(slots, at)
		s.put(jobResourcesBucket, id, resource)
		if resource.Spec.ChannelID != "" {
			channel, err := readRecord[CommunicationChannel](tx, channelsBucket, resource.Spec.ChannelID)
			if err != nil {
				return err
			}
			channel.LeaseUntil, channel.LastTransition = c.LeaseUntil, at
			s.put(channelsBucket, channel.ID, channel)
		}
	}
	run.LeaseUntil, run.LastTransition = c.LeaseUntil, at
	saveJobRun(s, &before, run)
	r.Run = run
	return nil
}

// Even a confirmed effect cannot authorize another decision after the driver
// lost its session. Keep the owner available for cleanup and unknown completion.
func actionBlocksContinuation(a *JobAction) bool {
	return a != nil && (a.Status == EffectAuthorized || a.Status == EffectUnknown || a.SessionLost)
}

func yieldJob(tx *bbolt.Tx, s *jobChanges, cmd StateCommand, c YieldJob, r *JobResult) error {
	at := cmd.At
	run, err := ownedJob(tx, c.JobOwner, at)
	if err != nil {
		return err
	}
	if len(run.Resources) != 0 || actionBlocksContinuation(run.PendingAction) {
		return reject("effect_uncertain", "only a resource-free checkpoint with known effects can yield")
	}
	before := *run
	stopIfElapsed(run, cmd)
	run.Status, run.LastTransition = JobReady, at
	run.ReadySince = at
	if pausePending(run) {
		run.Status = JobPaused
	}
	if run.CancelRequested {
		run.Status = JobCancelled
		if run.Lifecycle != nil && run.Lifecycle.Stopped && run.ActionCount > 0 {
			run.Status = JobUnknown
		}
	}
	if err := endJobAttempt(tx, s, run, at, run.Status); err != nil {
		return err
	}
	saveJobRun(s, &before, run)
	r.Run = run
	return nil
}

func nextJobEvent(tx *bbolt.Tx, run *JobRun) (*JobEvent, error) {
	return nextJobEventExcept(tx, run, "")
}

func nextJobEventExcept(tx *bbolt.Tx, run *JobRun, consumed string) (*JobEvent, error) {
	if dependencyPending(run) {
		return dependencyEvent(run)
	}
	if run.WaitKey == "" {
		return nil, nil
	}
	prefix := []byte(jobKey(run.TenantID, run.ID, run.WaitKey))
	cursor := tx.Bucket(jobEventKeysBucket).Cursor()
	k, v := cursor.Seek(prefix)
	if consumed != "" && bytes.Equal(v, []byte(jobKey(run.TenantID, run.ID, consumed))) {
		k, v = cursor.Next()
	}
	if k == nil || !bytes.HasPrefix(k, prefix) {
		return nil, nil
	}
	return readRecord[JobEvent](tx, jobEventsBucket, string(v))
}

func advanceJob(tx *bbolt.Tx, s *jobChanges, cmd StateCommand, c AdvanceJob, r *JobResult) error {
	at := cmd.At
	run, err := ownedJob(tx, c.JobOwner, at)
	if err != nil {
		return err
	}
	before := *run
	if c.ExpectedStep != run.Step || run.Step == math.MaxUint64 {
		return reject("step_conflict", "checkpoint version changed")
	}
	if len(c.State) > 1<<20 || len(c.Input) > 1<<20 || len(c.Result) > 1<<20 || len(c.Error) > 4096 {
		return reject("invalid", "checkpoint, action, and result limits exceeded")
	}
	if actionBlocksContinuation(run.PendingAction) {
		if run.PendingAction.Status == EffectAuthorized || c.Kind != JobComplete || c.Status != JobUnknown {
			return reject("effect_uncertain", "an unresolved effect cannot be replayed or hidden by a new checkpoint")
		}
	}
	if run.CancelRequested && c.Kind != JobComplete {
		return reject("cancel_requested", "cancellation prevents further actions and checkpoints")
	}
	// A release decision may already have closed the driver. Commit its
	// quiescent boundary as paused, never resume a closed physical session.
	if c.ReleaseOnWait && c.Kind != JobWait {
		return reject("invalid", "release applies only to wait decisions")
	}
	if c.ReserveOnWait && (c.Kind != JobWait || c.ReleaseOnWait || run.Reservation == nil) {
		return reject("invalid", "reservation waits require the pinned reservation mode")
	}
	if c.ReserveOnWait && !c.Quiescent {
		return reject("not_quiescent", "reservation waits require driver quiescence")
	}
	if run.Reservation != nil && (c.Kind == JobCheckpoint || c.Kind == JobWait && !c.ReserveOnWait) {
		return reject("invalid", "cannot discard a reserved operation checkpoint")
	}
	if run.Status == JobPaused && !run.CancelRequested && !(c.Kind == JobComplete && c.Status == JobUnknown) {
		return reject("pause_requested", "a parked attempt cannot advance")
	}
	if pausePending(run) && c.Kind != JobComplete && !c.ReleaseOnWait && !c.ReserveOnWait {
		return reject("pause_requested", "pause prevents further actions and checkpoints")
	}
	var signal *JobEvent
	if dependencyPending(run) {
		if err := consumeDependency(run, at, c); err != nil {
			return err
		}
	} else if c.EventID != "" {
		event, err := readRecord[JobEvent](tx, jobEventsBucket, jobKey(run.TenantID, run.ID, c.EventID))
		if err != nil {
			return err
		}
		if run.WaitKey == "" || event.Key != run.WaitKey || !event.ConsumedAt.IsZero() {
			return reject("event_conflict", "event does not match this wait or was consumed")
		}
		event.ConsumedAt = at
		signal = event
		s.put(jobEventsBucket, jobKey(run.TenantID, run.ID, event.ID), event)
		s.del(jobEventKeysBucket, jobKey(run.TenantID, run.ID, event.Key, event.ID))
	} else if (run.WaitKey != "" || !run.WakeAt.IsZero()) && !run.CancelRequested && !(c.Kind == JobComplete && c.Status != JobSucceeded) {
		if run.WakeAt.IsZero() || at.Before(run.WakeAt) {
			return reject("not_ready", "wait needs a matching event or due timer")
		}
	}
	if run.Reservation != nil && c.Kind == JobDoAction {
		if err := checkReservationAction(run, c, signal, lifecycleTime(cmd)); err != nil {
			return err
		}
	}
	run.State, run.PendingAction, run.WaitKey, run.WakeAt = bytes.Clone(c.State), nil, "", time.Time{}
	run.Step++
	run.LastTransition = at
	switch c.Kind {
	case JobDoAction:
		if !validIdentity(c.Operation) || run.Binding == nil || run.ActionCount == math.MaxUint64 {
			return reject("invalid", "action requires a semantic operation and a driver binding")
		}
		if err := chargeActionRates(tx, s, run, lifecycleTime(cmd)); err != nil {
			return err
		}
		run.ActionCount++
		action := &JobAction{TenantID: run.TenantID, RunID: run.ID, Sequence: run.ActionCount, AttemptID: run.AttemptID, Operation: c.Operation, Input: bytes.Clone(c.Input), Status: EffectAuthorized, AuthorizedAt: at}
		run.PendingAction, run.Status = action, JobRunning
		s.put(jobActionsBucket, jobActionKey(run.TenantID, run.ID, action.Sequence), action)
		r.Action = action
	case JobCheckpoint:
		run.Status = JobRunning
	case JobWait:
		if (c.WaitKey == "" && c.WakeAt.IsZero()) || (c.WaitKey != "" && !validIdentity(c.WaitKey)) || (!c.WakeAt.IsZero() && !c.WakeAt.After(at)) {
			return reject("invalid", "wait requires a correlation key or future timer")
		}
		run.Status, run.WaitKey, run.WakeAt = JobWaiting, c.WaitKey, c.WakeAt
		if l := run.Lifecycle; l != nil && !run.WakeAt.IsZero() && run.WakeAt.Before(l.NextPollAt) {
			run.WakeAt = l.NextPollAt
		}
		if c.ReleaseOnWait {
			if !c.Quiescent {
				return reject("not_quiescent", "releasing a wait requires driver quiescence")
			}
			if err := releaseJobResources(tx, s, &before, at, true, false, JobWaiting); err != nil {
				return err
			}
		}
		if c.ReserveOnWait {
			if err := detachReservation(tx, s, &before, run, at, c.WakeAt); err != nil {
				return err
			}
		}
		if len(run.Resources) == 0 || c.ReleaseOnWait || c.ReserveOnWait {
			if err := endJobAttempt(tx, s, run, at, JobWaiting); err != nil {
				return err
			}
		}
		// The consumed signal is still in Bolt until staged writes commit.
		// Control state, a spawned child, a release or a grant prove v27 or later.
		// Preserve the original outcome when replaying legacy v8 runs.
		consumed := ""
		// A child completion with the same ID as a queued inbox message
		// has an empty previous wait key and cannot consume that message.
		if before.WaitKey != "" && (c.ReleaseOnWait || before.Control != nil || before.ParentID != "" || before.Lifecycle != nil) {
			consumed = c.EventID
		}
		event, err := nextJobEventExcept(tx, run, consumed)
		if err != nil {
			return err
		}
		if pausePending(run) {
			run.Status = JobPaused
		} else if event != nil {
			if run.OwnerID == "" {
				run.Status = JobReady
				run.ReadySince = at
			} else {
				run.Status = JobRunning
			}
		}
	case JobComplete:
		if c.Status != JobSucceeded && c.Status != JobFailed && c.Status != JobCancelled && c.Status != JobUnknown {
			return reject("invalid", "completion requires a terminal outcome")
		}
		if run.CancelRequested && c.Status == JobSucceeded {
			return reject("cancel_requested", "a cancelled workflow must retain its cancellation intent")
		}
		stopIfElapsed(run, cmd)
		run.Status, run.Result, run.Error = c.Status, bytes.Clone(c.Result), c.Error
		if run.Lifecycle != nil && run.Lifecycle.Stopped && run.ActionCount == 0 && c.Status == JobSucceeded {
			run.Status, run.Result, run.Error = JobCancelled, nil, run.Lifecycle.Reason
		}
		if run.Lifecycle != nil && run.Lifecycle.Stopped && run.ActionCount > 0 {
			run.Status = JobUnknown
		}
		if !c.Quiescent {
			run.Status = JobUnknown
		}
		if before.Reservation != nil && run.Status != JobUnknown && !reservationSettled(&before, c) &&
			!(run.CancelRequested && run.Status == JobCancelled) {
			return reject("effect_uncertain", "reservation release needs a confirmed operation outcome")
		}
		if err := releaseJobResources(tx, s, &before, at, c.Quiescent, false, run.Status); err != nil {
			return err
		}
		run.Reservation = nil
		if err := endJobAttempt(tx, s, run, at, run.Status); err != nil {
			return err
		}
	default:
		return reject("invalid", "unknown job decision")
	}
	saveJobRun(s, &before, run)
	r.Run = run
	return nil
}

func completeJobAction(tx *bbolt.Tx, s *jobChanges, at time.Time, c CompleteJobAction, r *JobResult) error {
	run, err := ownedJob(tx, c.JobOwner, at)
	if err != nil {
		return err
	}
	before := *run
	if run.PendingAction == nil || run.PendingAction.Sequence != c.Sequence || run.PendingAction.Status != EffectAuthorized || run.PendingAction.AttemptID != c.AttemptID {
		return reject("stale_action", "action authorization changed or was already completed")
	}
	if c.Status != EffectSucceeded && c.Status != EffectFailed && c.Status != EffectUnknown {
		return reject("invalid", "action requires a known result or explicit uncertainty")
	}
	if len(c.Result) > 1<<20 || len(c.Error) > 4096 {
		return reject("invalid", "action result limit exceeded")
	}
	action := *run.PendingAction
	action.Status, action.Result, action.Error, action.FinishedAt = c.Status, bytes.Clone(c.Result), c.Error, at
	action.SessionLost = c.SessionLost
	recordReservationSubmit(run, action)
	run.PendingAction, run.LastTransition = &action, at
	s.put(jobActionsBucket, jobActionKey(run.TenantID, run.ID, c.Sequence), &action)
	saveJobRun(s, &before, run)
	r.Run, r.Action = run, &action
	return nil
}

func endJobAttempt(tx *bbolt.Tx, s *jobChanges, run *JobRun, at time.Time, status JobStatus) error {
	attempt, err := readRecord[JobAttempt](tx, jobAttemptsBucket, jobKey(run.TenantID, run.ID, run.AttemptID))
	if err != nil {
		return err
	}
	attempt.Status, attempt.FinishedAt = status, at
	s.put(jobAttemptsBucket, jobKey(run.TenantID, run.ID, attempt.ID), attempt)
	if err := changeJobQuotas(tx, s, run, false); err != nil {
		return err
	}
	run.OwnerID, run.AttemptID, run.LeaseUntil = "", "", time.Time{}
	return nil
}

func releaseJobResources(tx *bbolt.Tx, s *jobChanges, run *JobRun, at time.Time, quiescent, expired bool, status JobStatus) error {
	for _, id := range run.Resources {
		resource, i, err := ownedJobResource(tx, run, id, at, expired)
		if err != nil {
			return err
		}
		if resource.Spec.ChannelID != "" {
			channel, err := readRecord[CommunicationChannel](tx, channelsBucket, resource.Spec.ChannelID)
			if err != nil {
				return err
			}
			matches := channel.OwnerID == run.OwnerID && channel.Epoch == resource.ChannelEpoch && channel.ActiveAttemptID == "" && (channel.State == ChannelOwned || (expired && channel.State == ChannelBlocked))
			if !matches && !expired {
				return reject("stale_owner", "gateway authority changed")
			}
			// Legacy operator recovery may have already excluded this owner and
			// reassigned the gateway. Expire the abandoned job without touching
			// that newer authority. Its generic resource still needs resolution.
			if matches {
				if err := checkTime(channel, at); err != nil {
					return err
				}
				if quiescent {
					channel.State, channel.OwnerID, channel.LeaseUntil = ChannelAvailable, "", time.Time{}
				} else {
					channel.State = ChannelBlocked
				}
				channel.LastTransition = at
				s.put(channelsBucket, channel.ID, channel)
			}
		}
		// Local cleanup or cancellation after an action cannot establish
		// that a provider stopped consuming a pooled unit. A handler can
		// separately report a confirmed cancellation without local intent.
		// Preserve the established exclusive-resource release contract.
		uncertain := status == JobUnknown || run.CancelRequested && run.ActionCount > 0
		release := quiescent && (resource.Spec.Capacity == 1 && run.Reservation == nil || !uncertain)
		resource.finishReservation(i, at, release)
		s.put(jobResourcesBucket, id, resource)
	}
	return nil
}

func signalJob(tx *bbolt.Tx, s *jobChanges, at time.Time, c SignalJob, r *JobResult) error {
	return deliverJobEvent(tx, s, at, c, r, nil)
}

// A controller or callback supplies the run it authorized in this transaction.
// Ordinary signal senders must pass the unmanaged-run check here.
func deliverJobEvent(tx *bbolt.Tx, s *jobChanges, at time.Time, c SignalJob, r *JobResult, run *JobRun) error {
	if !validIdentity(c.EventID) || !validIdentity(c.Key) || len(c.Data) > 1<<20 {
		return reject("invalid", "event identity, correlation key and data of at most 1 MiB are required")
	}
	if run == nil {
		var err error
		run, err = readRecord[JobRun](tx, jobRunsBucket, jobKey(c.TenantID, c.RunID))
		if err != nil {
			return err
		}
		if managedJob(run) {
			return reject("resource_denied", "use the current controller and revision")
		}
	} else if run.TenantID != c.TenantID || run.ID != c.RunID {
		return reject("resource_denied", "event is outside the authorized run")
	}
	key := jobKey(c.TenantID, c.RunID, c.EventID)
	if tx.Bucket(jobEventsBucket).Get([]byte(key)) != nil {
		event, err := readRecord[JobEvent](tx, jobEventsBucket, key)
		if err != nil {
			return err
		}
		if event.Key != c.Key || !bytes.Equal(event.Data, c.Data) {
			return reject("event_conflict", "event ID was already used with different data")
		}
		r.Event, r.Run = event, run
		return nil
	}
	if run.Status.Terminal() {
		return reject("not_ready", "terminal jobs cannot accept new events")
	}
	event := &JobEvent{TenantID: c.TenantID, RunID: c.RunID, ID: c.EventID, Key: c.Key, Data: bytes.Clone(c.Data), At: at}
	s.put(jobEventsBucket, key, event)
	s.index(jobEventKeysBucket, jobKey(c.TenantID, c.RunID, c.Key, c.EventID), []byte(key))
	before := *run
	if run.Status == JobWaiting && run.WaitKey == c.Key {
		if run.OwnerID == "" {
			run.Status = JobReady
			run.ReadySince = at
		} else {
			run.Status = JobRunning
		}
	}
	// Inbox delivery need not invalidate an in-flight checkpoint's timestamp.
	// Consumption is serialized by Step and the event's consumed marker.
	saveJobRun(s, &before, run)
	r.Run, r.Event = run, event
	return nil
}

func cancelJob(tx *bbolt.Tx, s *jobChanges, cmd StateCommand, c CancelJob, r *JobResult) error {
	return requestJobCancellation(tx, s, cmd, c, r, false)
}

func requestJobCancellation(tx *bbolt.Tx, s *jobChanges, cmd StateCommand, c CancelJob, r *JobResult, controlled bool) error {
	at := cmd.At
	if len(c.Reason) > 4096 {
		return reject("invalid", "cancellation reason is too long")
	}
	run, err := readRecord[JobRun](tx, jobRunsBucket, jobKey(c.TenantID, c.RunID))
	if err != nil {
		return err
	}
	before := *run
	if !controlled && managedJob(run) {
		return reject("resource_denied", "use the current controller and revision")
	}
	if !run.Status.Terminal() && !run.CancelRequested {
		run.CancelRequested, run.CancelRequestedAt, run.CancelReason = true, at, c.Reason
		if run.OwnerID == "" {
			run.Status = JobCancelled
			run.LastTransition = later(run.LastTransition, at)
		}
		stopIfElapsed(run, cmd)
		// Intent has its own timestamp. It must not make an in-flight known
		// action result or renewal stale solely by winning consensus first.
		saveJobRun(s, &before, run)
	}
	r.Run = run
	return nil
}

func wakeJob(tx *bbolt.Tx, s *jobChanges, at time.Time, c WakeJob, r *JobResult) error {
	run, err := readRecord[JobRun](tx, jobRunsBucket, jobKey(c.TenantID, c.RunID))
	if err != nil {
		return err
	}
	if run.Status != JobWaiting || run.OwnerID != "" || run.WakeAt.IsZero() || !run.WakeAt.Equal(c.WakeAt) || at.Before(run.WakeAt) {
		return reject("not_due", "observed timer is not due or changed")
	}
	before := *run
	run.Status, run.LastTransition = JobReady, later(run.LastTransition, at)
	run.ReadySince = at
	saveJobRun(s, &before, run)
	r.Run = run
	return nil
}

func expireJob(tx *bbolt.Tx, s *jobChanges, cmd StateCommand, c ExpireJob, r *JobResult) error {
	at := cmd.At
	run, err := readRecord[JobRun](tx, jobRunsBucket, jobKey(c.TenantID, c.RunID))
	if err != nil {
		return err
	}
	if !validIdentity(c.OwnerID) || run.OwnerID != c.OwnerID || run.AttemptID != c.AttemptID || !run.LeaseUntil.Equal(c.LeaseUntil) {
		return reject("stale_owner", "observed job claim changed")
	}
	if at.Before(run.LeaseUntil) || at.Before(run.LastTransition) {
		return reject("not_due", "job ownership has not expired")
	}
	before := *run
	stopIfElapsed(run, cmd)
	unsafe := (run.Lifecycle != nil && run.Lifecycle.Stopped && run.ActionCount > 0) || len(run.Resources) != 0 || actionBlocksContinuation(run.PendingAction)
	if err := releaseJobResources(tx, s, run, at, false, true, JobUnknown); err != nil {
		return err
	}
	run.Reservation = nil
	if run.PendingAction != nil && run.PendingAction.Status == EffectAuthorized {
		action := *run.PendingAction
		action.Status, action.FinishedAt, action.Error = EffectUnknown, at, "owner expired before a durable result"
		run.PendingAction = &action
		s.put(jobActionsBucket, jobActionKey(run.TenantID, run.ID, action.Sequence), &action)
	}
	run.Status, run.LastTransition = JobReady, at
	run.ReadySince = at
	if run.PendingAction != nil && run.PendingAction.SessionLost {
		run.Status, run.Error = JobUnknown, "driver session could not continue"
	} else if unsafe {
		run.Status, run.Error = JobUnknown, "ownership expired; remote effects or session state may be uncertain"
	} else if run.CancelRequested {
		run.Status = JobCancelled
	} else if pausePending(run) {
		run.Status = JobPaused
	}
	if err := endJobAttempt(tx, s, run, at, JobUnknown); err != nil {
		return err
	}
	saveJobRun(s, &before, run)
	r.Run = run
	return nil
}

func resolveJobResource(tx *bbolt.Tx, s *jobChanges, command StateCommand, c ResolveJobResource, r *JobResult) error {
	if err := validResolution(c.Actor, c.Reason); err != nil {
		return err
	}
	if !c.Quiescent {
		return reject("not_quiescent", "resource recovery requires evidence that prior access stopped")
	}
	resource, err := readRecord[JobResource](tx, jobResourcesBucket, c.ResourceID)
	if err != nil {
		return err
	}
	slots := resource.reservations()
	i := slices.IndexFunc(slots, func(a JobResourceAllocation) bool {
		return a.State == ResourceBlocked && a.Epoch == c.Epoch
	})
	if i < 0 {
		return reject("stale_owner", "blocked resource epoch changed")
	}
	if command.At.Before(slots[i].LastTransition) {
		return reject("stale_time", "resolution predates the blocked resource")
	}
	if resource.Spec.ChannelID != "" {
		channel, err := readRecord[CommunicationChannel](tx, channelsBucket, resource.Spec.ChannelID)
		if err != nil {
			return err
		}
		if channel.Epoch < resource.ChannelEpoch {
			return reject("stale_owner", "gateway authority predates the resource allocation")
		}
		if channel.Epoch == resource.ChannelEpoch {
			if channel.ActiveAttemptID != "" || (channel.State != ChannelBlocked && channel.State != ChannelAvailable) || (channel.State == ChannelBlocked && channel.OwnerID != resource.OwnerID) {
				return reject("stale_owner", "resolve the gateway's current authority first")
			}
			if err := checkTime(channel, command.At); err != nil {
				return err
			}
			channel.State, channel.OwnerID, channel.LeaseUntil, channel.LastTransition = ChannelAvailable, "", time.Time{}, command.At
			s.put(channelsBucket, channel.ID, channel)
		}
		// A higher epoch proves that legacy recovery already authorized a new
		// owner. Resolve only our abandoned allocation, preserving that owner.
	}
	audit := &JobResolution{RequestID: command.RequestID, TenantID: slots[i].TenantID, RunID: slots[i].RunID, ResourceID: c.ResourceID, Epoch: c.Epoch, Actor: c.Actor, Reason: c.Reason, Quiescent: true, At: command.At}
	s.put(jobResolutionsBucket, command.RequestID, audit)
	resource.finishReservation(i, command.At, true)
	s.put(jobResourcesBucket, resource.Spec.ID, resource)
	r.Resource = resource.Receipt()
	return nil
}

func resolveJob(tx *bbolt.Tx, s *jobChanges, command StateCommand, c ResolveJob, r *JobResult) error {
	if err := validResolution(c.Actor, c.Reason); err != nil {
		return err
	}
	if c.Status != JobSucceeded && c.Status != JobFailed && c.Status != JobCancelled {
		return reject("invalid", "resolution requires a terminal outcome; uncertain actions cannot be automatically replayed")
	}
	if len(c.Result) > 1<<20 {
		return reject("invalid", "resolution result is too long")
	}
	run, err := readRecord[JobRun](tx, jobRunsBucket, jobKey(c.TenantID, c.RunID))
	if err != nil {
		return err
	}
	if run.Status != JobUnknown || run.Step != c.ExpectedStep || run.Step == math.MaxUint64 || command.At.Before(run.LastTransition) {
		return reject("step_conflict", "uncertain job checkpoint changed")
	}
	before := *run
	run.Status, run.Result, run.LastTransition = c.Status, bytes.Clone(c.Result), command.At
	run.Step++
	saveJobRun(s, &before, run)
	s.put(jobResolutionsBucket, command.RequestID, &JobResolution{RequestID: command.RequestID, TenantID: c.TenantID, RunID: c.RunID, Actor: c.Actor, Reason: c.Reason, Status: c.Status, At: command.At})
	r.Run = run
	return nil
}
