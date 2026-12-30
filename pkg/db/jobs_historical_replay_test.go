package db

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/gob"
	"io"
	"os"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/commit"
	"github.com/stretchr/testify/require"
	"go.etcd.io/bbolt"
)

// Entries and Snapshot are the actual old writer's bytes. Results and
// Retries are the old writer's answers before and after receipt compaction.
// See testdata/replay for the independent generation procedure.
type jobHistoryFixture struct {
	Version   uint32
	Snapshot  commit.Snapshot
	Entries   []commit.Entry
	Results   []StateResult
	FinalRuns []*JobRun
	Retries   []StateResult
}

func readJobHistory(t *testing.T, revision string) jobHistoryFixture {
	t.Helper()
	data, err := os.ReadFile("testdata/replay/" + revision + ".gob.gz.b64")
	require.NoError(t, err)
	z, err := gzip.NewReader(base64.NewDecoder(base64.StdEncoding, bytes.NewReader(data)))
	require.NoError(t, err)
	defer z.Close()
	raw, err := io.ReadAll(io.LimitReader(z, 1<<20))
	require.NoError(t, err)
	require.Less(t, len(raw), 1<<20)
	var f jobHistoryFixture
	require.NoError(t, gob.NewDecoder(bytes.NewReader(raw)).Decode(&f))
	require.Len(t, f.Results, len(f.Entries))
	require.Len(t, f.Retries, len(f.Entries))
	require.EqualValues(t, 11, f.Snapshot.Index)
	require.Greater(t, len(f.Entries), int(f.Snapshot.Index))
	return f
}

func TestHistoricalJobReplay(t *testing.T) {
	for _, tc := range []struct {
		revision  string
		version   uint32
		format    byte
		entries   int
		remaining int
	}{
		{"cc5e14a", 26, 7, 23, 1},
		{"7f6befa", 28, 21, 34, 4},
		{"4a84f16", 29, 22, 34, 4},
		{"27b4030", 30, 23, 34, 4},
		{"8c0927d", 31, 24, 34, 4},
		{"f405984", 32, 24, 34, 4},
		{"77b9c5c", 33, 24, 34, 4},
	} {
		f := readJobHistory(t, tc.revision)
		require.Equal(t, tc.version, f.Version)
		require.Len(t, f.Entries, tc.entries)
		require.Len(t, f.FinalRuns, tc.remaining)
		for _, mode := range []string{"log", "snapshot"} {
			t.Run(tc.revision+"/"+mode, func(t *testing.T) {
				f.replay(t, mode, tc.format)
			})
		}
	}
}

func (f jobHistoryFixture) replay(t *testing.T, mode string, format byte) {
	q, cleanup := NewTestDB(t)
	defer cleanup()
	apply := func(entries []commit.Entry, want []StateResult) {
		t.Helper()
		result := q.ApplyEntries(entries)
		require.NoError(t, result.Error)
		require.Len(t, result.StateResults, len(want))
		for i, r := range want {
			require.Equal(t, r, result.StateResults[i], "receipt for %s", r.RequestID)
		}
		require.Equal(t, entries[len(entries)-1].Index, q.LastAppliedIndex())
	}
	cut := f.Snapshot.Index
	if mode == "log" {
		apply(f.Entries[:cut], f.Results[:cut])
	} else {
		require.NoError(t, q.RestoreAt(bytes.NewReader(f.Snapshot.Data), cut))
	}
	require.Equal(t, cut, q.LastAppliedIndex())
	bus, err := q.GetJobResource("bus")
	require.NoError(t, err)
	require.Equal(t, ResourceOwned, bus.State)
	require.Equal(t, "reading", bus.RunID)
	action, err := q.GetJobAction("t", "reading", 1)
	require.NoError(t, err)
	require.Equal(t, EffectAuthorized, action.Status)
	event, err := q.GetJobEvent("t", "reading", "done")
	require.NoError(t, err)
	require.True(t, event.ConsumedAt.IsZero())

	// Include the prefix again. Overlap must not apply a second time.
	apply(f.Entries, f.Results[cut:])
	verifyFormat := func(expected byte) {
		t.Helper()
		require.NoError(t, q.db.View(func(tx *bbolt.Tx) error {
			require.Equal(t, []byte{expected}, tx.Bucket(metadataBucket).Get(formatKey))
			return nil
		}))
	}
	verifyFormat(format)
	compacted, err := q.GetJobReceiptCompaction("t", "reading")
	require.NoError(t, err)
	require.True(t, compacted.Complete)
	verifyRuns := func() {
		t.Helper()
		for _, expected := range f.FinalRuns {
			run, err := q.GetJobRun(expected.TenantID, expected.ID)
			require.NoError(t, err)
			require.Equal(t, expected, run, "run %s", expected.ID)
		}
	}
	verifyRuns()
	usage, err := q.GetJobLifecycleUsage("t")
	require.NoError(t, err)

	// Reissue each original request, including the conflict, using today's
	// envelope and a fresh observation. The old receipt remains authoritative.
	retries := make([]commit.Entry, len(f.Entries))
	for i, entry := range f.Entries {
		var cmd Command
		require.NoError(t, gob.NewDecoder(bytes.NewReader(entry.Data)).Decode(&cmd))
		require.NotNil(t, cmd.State)
		require.NotNil(t, cmd.State.Job)
		j := cmd.State.Job
		if j.Launch != nil || j.Claim != nil || j.Advance != nil || j.CompleteAction != nil ||
			j.Signal != nil || j.Purge != nil || !cmd.State.JobObservedAt.IsZero() {
			cmd.State.JobObservedAt = cmd.State.At.Add(time.Hour)
		}
		cmd.Version = cmd.State.CommandVersion()
		retries[i] = logEntry(t, q.LastAppliedIndex()+entry.Index, cmd)
	}
	apply(retries, f.Retries)
	// No pooled registration or maintenance command was proposed.
	verifyFormat(jobCallbackFormat)
	verifyRuns()
	after, err := q.GetJobLifecycleUsage("t")
	require.NoError(t, err)
	require.Equal(t, usage, after)
}
