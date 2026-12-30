package db

import (
	"time"

	djob "github.com/duravela/djob/sdk/go"
	"github.com/duravela/djob/sdk/go/handlers"
	"go.etcd.io/bbolt"
)

// OperationHintJob is constructed only for an authenticated tenant callback
// subject. No caller-supplied key, result, cancellation or payload is accepted.
type OperationHintJob struct {
	TenantID, RunID, Actor string
	OperationID, EventID   string
	GrantRevision          uint64
}

func grantOperationCallback(tx *bbolt.Tx, run *JobRun, target djob.OperationCallbackTarget, now time.Time) error {
	if !validController(target.Subject) || !validIdentity(target.OperationID) {
		return reject("invalid", "operation callback requires a subject and an operation ID")
	}
	if !managedJob(run) || run.Lifecycle == nil || run.ActionCount == 0 {
		return reject("not_ready", "callback requires a controlled, governed operation with a confirmed submission")
	}
	submit, err := readRecord[JobAction](tx, jobActionsBucket, jobActionKey(run.TenantID, run.ID, 1))
	if err != nil {
		return err
	}
	deadline, ok := handlers.AcceptedOperationDeadline(*run, *submit, target.OperationID)
	if !ok || !run.Definition.ReservationProfile && handlers.HasReservationOption(run.Definition) ||
		!now.Before(deadline) || run.OwnerID != "" && !now.Before(run.LeaseUntil) {
		return reject("not_ready", "no active operation wait matches the submitted operation")
	}
	run.Control.Callback = &djob.OperationCallbackGrant{
		OperationCallbackTarget: target, Revision: run.Control.Revision + 1, Deadline: deadline,
	}
	return nil
}

func hintOperation(tx *bbolt.Tx, s *jobChanges, cmd StateCommand, c OperationHintJob, r *JobResult) error {
	if !validIdentity(c.TenantID) || !validIdentity(c.RunID) || !validController(c.Actor) ||
		!validIdentity(c.OperationID) || !validIdentity(c.EventID) || c.GrantRevision == 0 ||
		c.EventID == handlers.OperationCancelID(c.OperationID) {
		return reject("invalid", "expected a scoped operation notification")
	}
	// Do not reveal whether a different run exists to a callback sender.
	denied := func() error { return reject("resource_denied", "operation callback not delegated") }
	run, err := readRecord[JobRun](tx, jobRunsBucket, jobKey(c.TenantID, c.RunID))
	if missing, ok := err.(*CommandRejection); ok && missing.Code == "not_found" {
		return denied()
	}
	if err != nil {
		return err
	}
	if !managedJob(run) || run.Lifecycle == nil || run.Control.Callback == nil {
		return denied()
	}
	grant := run.Control.Callback
	if grant.Subject != c.Actor || grant.OperationID != c.OperationID || grant.Revision != c.GrantRevision {
		return denied()
	}

	// The original revision fences an old grant even when a controller
	// later delegates to the same subject. Pause does not revoke a grant.
	// An accepted hint remains an inbox observation across handover.
	eventID := handlers.OperationHintID(c.OperationID, c.EventID)
	now := lifecycleTime(cmd)
	if tx.Bucket(jobEventsBucket).Get([]byte(jobKey(c.TenantID, c.RunID, eventID))) == nil {
		if run.CancelRequested || run.Status.Terminal() || !now.Before(grant.Deadline) ||
			run.OwnerID != "" && !now.Before(run.LeaseUntil) ||
			run.PendingAction != nil && (run.PendingAction.SessionLost || run.PendingAction.Status == EffectUnknown) {
			return reject("not_ready", "operation cannot receive a new notification")
		}
	}
	// The normal event transaction handles quotas, duplicates and wakeup.
	// A paused run only queues the hint. Lifecycle admission and the existing
	// minimum observation interval still apply independently.
	return deliverJobEvent(tx, s, now, SignalJob{
		TenantID: c.TenantID, RunID: c.RunID, EventID: eventID, Key: handlers.OperationKey(c.OperationID),
	}, r, run)
}
