package db

import (
	"math"
	"time"

	"go.etcd.io/bbolt"
)

// Maintenance changes the admission gate, never ownership, epoch, or the
// clock of an in-flight attempt. A separate clock also fences delayed claims
// that predate a reopen. Configuration and maintenance share one CAS.
func setResourceMaintenance(tx *bbolt.Tx, s *jobChanges, cmd StateCommand, c SetResourceMaintenance, result *JobResult) error {
	if err := validResolution(c.Actor, c.Reason); err != nil {
		return err
	}
	if !validIdentity(c.ResourceID) {
		return reject("invalid", "maintenance requires a resource ID")
	}
	r, err := readRecord[JobResource](tx, jobResourcesBucket, c.ResourceID)
	if err != nil {
		return err
	}
	if r.Revision != c.ExpectedRevision || r.Revision == math.MaxUint64 {
		return reject("revision_conflict", "resource revision changed")
	}
	if (r.Maintenance != nil) == c.Hold {
		return reject("invalid", "maintenance requires a change of state")
	}
	if cmd.At.Before(r.LastTransition) || cmd.At.Before(r.MaintenanceChangedAt) || cmd.At.Before(r.RateChangedAt) {
		return reject("stale_time", "maintenance predates a resource transition")
	}
	op := "reopen"
	r.Maintenance = nil
	if c.Hold {
		op = "hold"
		r.Maintenance = &ResourceMaintenance{Actor: c.Actor, Reason: c.Reason, At: cmd.At}
	}
	r.Revision++
	r.MaintenanceChangedAt = cmd.At
	s.put(jobResourcesBucket, c.ResourceID, r)
	s.put(jobResolutionsBucket, cmd.RequestID, &JobResolution{
		RequestID: cmd.RequestID, ResourceID: c.ResourceID, Actor: c.Actor,
		At: cmd.At, Reason: c.Reason, MaintenanceOperation: op, ResourceRevision: r.Revision,
	})
	result.Resource = r.Receipt()
	return nil
}

// An idle legacy worker may already own the channel when the hold begins.
// Check both acquire and claim, while allowing finish, renew and release.
func checkResourceMaintenance(tx *bbolt.Tx, channelID string, at time.Time) error {
	if tx.Bucket(metadataBucket).Get(formatKey)[0] < jobCapacityFormat {
		return nil
	}
	if tx.Bucket(jobResourcesBucket).Get([]byte(channelID)) == nil {
		return nil
	}
	r, err := readRecord[JobResource](tx, jobResourcesBucket, channelID)
	if err != nil {
		return err
	}
	if r.Spec.ChannelID == channelID {
		if r.Maintenance != nil {
			return reject("channel_busy", "gateway is held for maintenance")
		}
		if at.Before(r.MaintenanceChangedAt) {
			return reject("stale_time", "gateway claim predates maintenance")
		}
	}
	return nil
}
