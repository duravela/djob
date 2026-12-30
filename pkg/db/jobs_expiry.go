package db

import (
	"encoding/binary"
	"fmt"
	"math"
	"time"

	djob "github.com/duravela/djob/sdk/go"
	"go.etcd.io/bbolt"
)

// The first clock wins a tie. Use the same rule for selection and for
// settlement racing the sweep, before the latter clears the owner or pause.
func lifecycleClock(l *djob.JobLifecycle) (time.Time, string) {
	deadline, cause := l.ExpiresAt, "lifetime"
	consider := func(t time.Time, name string) {
		if t.Before(deadline) {
			deadline, cause = t, name
		}
	}
	consider(l.LastProgress.Add(l.Policy.MaxIdleTime), "idle")
	if !l.PausedAt.IsZero() {
		consider(l.PausedAt.Add(l.Policy.MaxPauseTime), "pause")
	}
	if !l.HeldAt.IsZero() {
		consider(l.HeldAt.Add(l.Policy.MaxResourceHoldTime), "resource_hold")
	}
	return deadline, cause
}

func priorExpiryCause(run *JobRun) string {
	l := run.Lifecycle
	if l.ExpiryCause != "" {
		return l.ExpiryCause
	}
	if at, cause := lifecycleClock(l); at.Equal(l.Deadline) {
		return cause
	}
	// A v28 immediate deadline can predate every clock. Do not invent the
	// exhausted counter when that command did not record one.
	return "legacy"
}

// Keep cardinality and scrape cost independent of tenants and retained jobs.
// Deltas are part of jobChanges so a rejected proposal cannot inflate totals.
var expiryCauses = [...]string{"lifetime", "idle", "pause", "resource_hold", "history", "attempts", "claim_budget", "tenant_history", "legacy"}

type expiryCounts [len(expiryCauses)]uint64

func (c *expiryCounts) add(cause string) {
	for i, name := range expiryCauses {
		if name == cause {
			c[i]++
			return
		}
	}
}

func expiryCount(tx *bbolt.Tx, name string) (uint64, error) {
	b := tx.Bucket(metadataBucket).Get([]byte("job_expired/" + name))
	if b == nil {
		return 0, nil
	}
	if len(b) != 8 {
		return 0, fmt.Errorf("invalid job expiry count for %s", name)
	}
	return binary.BigEndian.Uint64(b), nil
}

func (c expiryCounts) stage(tx *bbolt.Tx, s *jobChanges) error {
	for i, n := range c {
		if n == 0 {
			continue
		}
		name := expiryCauses[i]
		count, err := expiryCount(tx, name)
		if err != nil {
			return err
		}
		if math.MaxUint64-count < n {
			return fmt.Errorf("job expiry count overflow")
		}
		s.index(metadataBucket, "job_expired/"+name, binary.BigEndian.AppendUint64(nil, count+n))
	}
	return nil
}

// JobExpiryCauses is the fixed label order in StateInventory.Expiries.
func JobExpiryCauses() [len(expiryCauses)]string { return expiryCauses }
