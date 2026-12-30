package db

import (
	"testing"
	"time"

	"github.com/duravela/djob/pkg/commit"
	"github.com/stretchr/testify/require"
)

func TestReceiptRetentionAgesOnlyTrustedCompletedPurges(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	h.launch("t", "job", "legacy")
	for _, id := range []string{"old", "first", "later"} {
		start := lifeLaunch(id)
		start.JobObservedAt = h.at
		h.ok(start)
	}
	for _, id := range []string{"legacy", "old", "first", "later"} {
		for _, event := range []string{"a", "b"} {
			h.ok(jc(JobCommand{Signal: &SignalJob{TenantID: "t", RunID: id, EventID: event, Key: "update"}}))
		}
		h.ok(jc(JobCommand{Cancel: &CancelJob{TenantID: "t", RunID: id}}))
	}
	// The API timestamp is part of request identity and can be historical.
	// Only the observation on the final purge batch starts the retention period.
	day := 24 * time.Hour
	purge := func(id string, offset time.Duration, limit int) StateCommand {
		c := jc(JobCommand{Purge: &PurgeJob{TenantID: "t", RunID: id, FinishedBefore: h.at, Actor: "operator", Reason: "cleanup", BatchSize: limit}})
		c.At, c.JobObservedAt = h.at, h.at.Add(offset)
		return c
	}
	h.ok(purge("legacy", day, 10))
	// Replay a governed deletion from the previous command version. Even a
	// populated proposer timestamp on that envelope must retain v28 behavior.
	old := purge("old", day, 10)
	old.RequestID = "old-purge"
	h.index++
	r := h.db.ApplyEntries([]commit.Entry{logEntry(t, h.index, Command{Type: CmdState, Version: JobLifecycleCommandVersion, State: &old})})
	require.NoError(t, r.Error)
	require.Len(t, r.StateResults, 1)
	require.NoError(t, r.StateResults[0].Err())
	require.True(t, r.StateResults[0].Job.Deletion.ReceiptRetentionFrom.IsZero())
	require.True(t, h.ok(old).Job.Deletion.ReceiptRetentionFrom.IsZero())
	initial := h.ok(purge("first", day, 1)).Job.Deletion
	require.False(t, initial.CleanupComplete)
	require.True(t, initial.ReceiptRetentionFrom.IsZero())
	list := func(offset time.Duration) JobReceiptRetentionPage {
		page, err := h.db.ListJobReceiptRetentionCandidates(h.at.Add(offset), JobReceiptRetentionCursor{}, 16)
		require.NoError(t, err)
		return page
	}
	require.Empty(t, list(30*day).Candidates)
	final := h.ok(purge("first", 2*day, 10)).Job.Deletion
	require.True(t, final.CleanupComplete)
	require.Equal(t, h.at.Add(2*day), final.ReceiptRetentionFrom)
	h.ok(purge("later", 3*day, 10))
	restoreDependencyState(t, h)
	require.Empty(t, list(2*day-time.Nanosecond).Candidates)
	page := list(2 * day)
	require.Equal(t, 3, page.Scanned, "legacy runs have no retained lifecycle charge")
	require.Equal(t, []JobReceiptRetentionCandidate{{TenantID: "t", RunID: "first"}}, page.Candidates)
	require.Len(t, list(3*day).Candidates, 2)
	_, err := h.db.ListJobReceiptRetentionCandidates(h.at, JobReceiptRetentionCursor{}, 0)
	require.Error(t, err)
}
