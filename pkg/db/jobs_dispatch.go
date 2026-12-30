package db

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"go.etcd.io/bbolt"
)

func prefixEnd(prefix []byte) []byte {
	end := bytes.Clone(prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] != 255 {
			end[i]++
			return end[:i+1]
		}
	}
	return nil
}

// ListDispatchJobs is a trusted worker discovery query, never a public tenant
// list. The global ready index is already maintained by v8 writers. Skipping a
// locally full tenant seeks past its entire namespace rather than walking every
// queued run. At most limit rows and len(skipTenants) skipped namespaces are read.
func (q *DB) ListDispatchJobs(after []byte, limit int, skipTenants []string) (JobRecordPage, error) {
	if err := queryLimit(limit); err != nil {
		return JobRecordPage{}, err
	}
	if len(skipTenants) > 1024 {
		return JobRecordPage{}, fmt.Errorf("too many dispatch tenant exclusions")
	}
	skipped := make(map[string]bool, len(skipTenants))
	for _, id := range skipTenants {
		if !validIdentity(id) {
			return JobRecordPage{}, fmt.Errorf("invalid dispatch tenant exclusion")
		}
		skipped[id] = true
	}
	page := JobRecordPage{}
	observed := time.Now() // Discovery hint only. The replicated claim uses its own observation.
	err := q.db.View(func(tx *bbolt.Tx) error {
		cursor := tx.Bucket(jobReadyBucket).Cursor()
		key, value := pageStart(cursor, after)
		inspected := 0
		for key != nil && inspected < limit {
			if len(key) < 4 {
				return fmt.Errorf("invalid ready job tenant key")
			}
			n := uint64(binary.BigEndian.Uint32(key[:4]))
			if n == 0 || n > 256 || n+4 > uint64(len(key)) {
				return fmt.Errorf("invalid ready job tenant prefix")
			}
			tenant := string(key[4 : 4+n])
			if skipped[tenant] {
				end := prefixEnd(key[:4+n])
				if end == nil {
					key = nil
					break
				}
				key, value = cursor.Seek(end)
				continue
			}
			run, err := readRecord[JobRun](tx, jobRunsBucket, string(value))
			if err != nil {
				return err
			}
			if run.TenantID != tenant || run.Status != JobReady {
				return fmt.Errorf("inconsistent ready job index")
			}
			inspected++
			eligible, err := lifecycleDispatchCapacity(tx, run)
			if err != nil {
				return err
			}
			if eligible && !run.WakeAt.IsZero() {
				eligible, err = claimWakeReady(tx, run, observed)
				if err != nil {
					return err
				}
			}
			if eligible {
				eligible, err = dispatchResourcesAvailable(tx, run, observed, &page.RetryAt)
				if err != nil {
					return err
				}
			}
			if eligible {
				page.Entries = append(page.Entries, JobRecordEntry{Record: JobRecord{Run: run}, Cursor: bytes.Clone(key)})
			}
			page.NextCursor = bytes.Clone(key)
			key, value = cursor.Next()
		}
		if key == nil {
			page.NextCursor = nil
		}
		return nil
	})
	return page, err
}

// Advisory only. A stale page cannot authorize work. The claim transaction
// rechecks the counters and the actual cost of its receipt.
func lifecycleDispatchCapacity(tx *bbolt.Tx, run *JobRun) (bool, error) {
	l := run.Lifecycle
	if l == nil {
		return true, nil
	}
	p, err := lifecyclePolicy(tx, run.TenantID)
	if err != nil {
		return false, err
	}
	u, err := lifecycleUsage(tx, run.TenantID)
	if err != nil {
		return false, err
	}
	charge := claimCharge(run)
	return !l.Stopped && !l.Elapsed && run.AttemptCount < l.Policy.MaxAttempts &&
		claimFits(run, l.HistoryBytes, l.Policy.MaxHistoryBytes) &&
		u.HistoryBytes <= p.MaxTenantHistoryBytes && charge <= p.MaxTenantHistoryBytes-u.HistoryBytes &&
		u.Running < p.MaxRunning && (run.Reservation != nil || len(run.Resources) == 0 || u.HeldResources < p.MaxHeldResources && uint64(len(run.Resources)) <= p.MaxHeldResources-u.HeldResources), nil
}

// The ready index includes jobs waiting for a shared device. Check grants,
// resources and their underlying gateway in this same read transaction.
// Nothing is reserved here. claimJob repeats every authoritative check.
func dispatchResourcesAvailable(tx *bbolt.Tx, run *JobRun, observed time.Time, retryAt *time.Time) (bool, error) {
	var eligibleAt time.Time
	reserving := reservesPool(run)
	if reserving && (run.Lifecycle == nil || len(run.Resources) == 0) {
		return false, nil
	}
	for _, id := range run.Resources {
		resource, err := grantedJobResource(tx, run.TenantID, id)
		if err != nil {
			var rejection *CommandRejection
			if errors.As(err, &rejection) && rejection.Code == "resource_denied" {
				return false, nil
			}
			return false, err
		}
		if run.Reservation != nil {
			i := detachedSlot(resource, run)
			if i < 0 || observed.Before(resource.reservations()[i].LastTransition) {
				return false, nil
			}
			continue
		}
		if reserving && !logicalPool(resource) || !resource.CanClaim() || observed.Before(resource.LastTransition) || observed.Before(resource.MaintenanceChangedAt) {
			return false, nil
		}
		eligibleAt = later(eligibleAt, resource.ClaimNextAt)
		if id := resource.Spec.ChannelID; id != "" {
			channel, err := readRecord[CommunicationChannel](tx, channelsBucket, id)
			if err != nil {
				return false, err
			}
			if channel.State != ChannelAvailable || channel.ActiveAttemptID != "" {
				return false, nil
			}
		}
	}
	// All required lanes must allow this run. Wake the dispatcher for
	// the earliest eligible run across the bounded page.
	if observed.Before(eligibleAt) {
		if retryAt.IsZero() || eligibleAt.Before(*retryAt) {
			*retryAt = eligibleAt
		}
		return false, nil
	}
	return true, nil
}

// ListUnfundedJobClaims is a bounded upgrade pass over the ready index.
// v28 could admit impossible grants. v29 rejects them at admission and
// schedules any subsequently exhausted grants on the regular due index.
func (q *DB) ListUnfundedJobClaims(after []byte, limit int) (JobRunPage, error) {
	if err := queryLimit(limit); err != nil {
		return JobRunPage{}, err
	}
	var page JobRunPage
	err := q.db.View(func(tx *bbolt.Tx) error {
		cursor := tx.Bucket(jobReadyBucket).Cursor()
		k, v := pageStart(cursor, after)
		for n := 0; k != nil && n < limit; n++ {
			run, err := readRecord[JobRun](tx, jobRunsBucket, string(v))
			if err != nil {
				return err
			}
			if exhaustedReadyRun(run) {
				page.Runs = append(page.Runs, *run)
			}
			page.NextCursor = bytes.Clone(k)
			k, v = cursor.Next()
		}
		if k == nil {
			page.NextCursor = nil
		}
		return nil
	})
	return page, err
}
