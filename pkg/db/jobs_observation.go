package db

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"time"

	"go.etcd.io/bbolt"
)

// JobObservation is a read-only projection of a job. In particular, waiting
// does not retain a checkpoint, driver configuration, input or action result.
type JobObservation struct {
	TenantID, ID string
	Definition   struct {
		ID, Handler, HandlerVersion string
		Revision                    uint64
	}
	Status                          JobStatus
	Step, ActionCount, AttemptCount uint64
	Control                         *struct {
		Revision       uint64
		PauseRequested bool
	}
	CancelRequested bool
	PendingAction   *struct{ Status EffectStatus }
	Lifecycle       *struct {
		Revision    uint64
		Deadline    time.Time
		ExpiryCause string
	}
	WakeAt time.Time
}

// JobObservationKey is a process-local wake hint. It carries no authority
// and is never part of a replicated command or receipt.
type JobObservationKey string

func ObservationKey(tenant, runID string) (JobObservationKey, error) {
	if !validIdentity(tenant) || !validIdentity(runID) {
		return "", reject("invalid", "tenant and run ID are required")
	}
	return JobObservationKey(jobKey(tenant, runID)), nil
}

// One metadata value freezes the baseline of all existing runs at activation.
// Until activation, historical writers only record the applied position.
// No startup scan or per-run migration is required.
var jobObservationStartKey = []byte("job_observation_start")

func observationBaseline(tx *bbolt.Tx, applied uint64) (uint64, error) {
	meta := tx.Bucket(metadataBucket)
	if meta.Get(formatKey)[0] < jobCallbackFormat {
		return applied, nil
	}
	raw := meta.Get(jobObservationStartKey)
	if len(raw) != 8 {
		return 0, fmt.Errorf("missing or invalid job observation baseline")
	}
	n := binary.BigEndian.Uint64(raw)
	if n == 0 || n > applied {
		return 0, fmt.Errorf("inconsistent job observation baseline")
	}
	return n, nil
}

// These keys share the existing job counter bucket with "tenant" and "group"
// quotas. Length-prefixed namespaces cannot alias, even with embedded NULs.
func observationCounterKey(runKey string) []byte {
	return []byte(jobKey("observation") + runKey)
}

// jobCommit collects hints from the *actual* run writes, including dependent
// parents, scheduled batches and primary purge. Only a successful transaction
// exposes the collected keys. Use the entry index, never the batch's final
// applied index: two replicas may commit identical entries in different batches.
type jobCommit struct {
	index uint64
	keys  []JobObservationKey
}

func (c *jobCommit) observe(tx *bbolt.Tx, writes jobChanges, accountingOnly bool) error {
	active := tx.Bucket(metadataBucket).Get(formatKey)[0] >= jobCallbackFormat
	for _, w := range writes {
		if !bytes.Equal(w.bucket, jobRunsBucket) {
			continue
		}
		if accountingOnly && !w.remove {
			// Successful lease renewals and duplicate receipt charges need not
			// interrupt a wait unless the charge exhausted a lifecycle grant.
			l := w.value.(*JobRun).Lifecycle
			if l == nil || (!l.Elapsed && !l.Stopped) {
				continue
			}
		}
		if active {
			key := observationCounterKey(w.key)
			b := tx.Bucket(jobCountersBucket)
			if w.remove {
				if err := b.Delete(key); err != nil {
					return err
				}
			} else if err := b.Put(key, binary.BigEndian.AppendUint64(nil, c.index)); err != nil {
				return err
			}
		}
		c.keys = append(c.keys, JobObservationKey(w.key))
	}
	return nil
}

// ObserveJob returns one committed read of the metadata, local applied index
// and last observed change. Even not_found supplies an applied index so a
// caller can distinguish a lagging replica from a caught-up deletion.
func (q *DB) ObserveJob(tenant, runID string) (run *JobObservation, applied, revision uint64, err error) {
	key, err := ObservationKey(tenant, runID)
	if err != nil {
		return nil, 0, 0, err
	}
	err = q.db.View(func(tx *bbolt.Tx) error {
		var e error
		applied, e = readAppliedIndex(tx)
		if e != nil {
			return e
		}
		row, e := readRecord[JobObservation](tx, jobRunsBucket, string(key))
		if e != nil {
			return e
		}
		if row.TenantID != tenant || row.ID != runID {
			return fmt.Errorf("inconsistent job observation identity")
		}
		start, e := observationBaseline(tx, applied)
		if e != nil {
			return e
		}
		revision = start
		if data := tx.Bucket(jobCountersBucket).Get(observationCounterKey(string(key))); data != nil {
			if len(data) != 8 || tx.Bucket(metadataBucket).Get(formatKey)[0] < jobCallbackFormat {
				return fmt.Errorf("invalid job observation index")
			}
			revision = binary.BigEndian.Uint64(data)
			if revision < start || revision > applied {
				return fmt.Errorf("inconsistent job observation index")
			}
		}
		run = row
		return nil
	})
	return run, applied, revision, err
}
