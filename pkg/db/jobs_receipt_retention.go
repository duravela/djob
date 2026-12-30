package db

import (
	"bytes"
	"fmt"
	"time"

	"go.etcd.io/bbolt"
)

// JobReceiptRetentionCursor bounds each pass at the last key present when
// the pass started. A stream of later keys cannot postpone wraparound.
type JobReceiptRetentionCursor struct{ After, Through []byte }

type JobReceiptRetentionCandidate struct {
	TenantID, RunID string
	Step            uint64
}

type JobReceiptRetentionPage struct {
	Candidates          []JobReceiptRetentionCandidate
	Scanned, InProgress int
	Next                JobReceiptRetentionCursor
}

// ListJobReceiptRetentionCandidates scans at most limit outstanding lifecycle
// charges, including incomplete purges and protected or in-progress receipts.
// The deletion is permanent and its final cleanup time is immutable. Initiation
// uses the same step-checked command as manual compaction.
func (q *DB) ListJobReceiptRetentionCandidates(cutoff time.Time, cursor JobReceiptRetentionCursor, limit int) (JobReceiptRetentionPage, error) {
	var page JobReceiptRetentionPage
	if err := queryLimit(limit); err != nil {
		return page, err
	}
	err := q.db.View(func(tx *bbolt.Tx) error {
		c := tx.Bucket(jobLifecycleRetainedBucket).Cursor()
		end := cursor.Through
		if len(end) == 0 {
			end, _ = c.Last()
		}
		k, _ := pageStart(c, cursor.After)
		for ; k != nil && bytes.Compare(k, end) <= 0; k, _ = c.Next() {
			if page.Scanned == limit {
				page.Next.Through = bytes.Clone(end)
				return nil
			}
			page.Scanned++
			page.Next.After = bytes.Clone(k)
			d, err := readRecord[JobDeletion](tx, jobDeletionBucket, string(k))
			if err != nil {
				return err
			}
			if string(k) != jobKey(d.TenantID, d.RunID) {
				return fmt.Errorf("inconsistent receipt retention identity")
			}
			if tx.Bucket(jobReceiptCompactionBucket).Get(k) != nil {
				page.InProgress++
				continue
			}
			if !d.CleanupComplete || d.ReceiptRetentionFrom.IsZero() || d.ReceiptRetentionFrom.After(cutoff) {
				continue
			}
			page.Candidates = append(page.Candidates, JobReceiptRetentionCandidate{
				TenantID: d.TenantID, RunID: d.RunID, Step: d.Step,
			})
		}
		page.Next = JobReceiptRetentionCursor{}
		return nil
	})
	return page, err
}
