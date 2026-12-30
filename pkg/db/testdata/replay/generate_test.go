// Run in the original writer's pkg/store with its own state_encoding.go.
// See README.md. Production and CI never regenerate these expectations.
package store

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/gob"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/commit"
	"github.com/duravela/djob/pkg/db"
	"github.com/stretchr/testify/require"
)

type history struct {
	Version   uint32
	Snapshot  commit.Snapshot
	Entries   []commit.Entry
	Results   []db.StateResult
	FinalRuns []*db.JobRun
	Retries   []db.StateResult
}

// The v26 writer predates lifecycle observations and control commands.
var observe func(*db.StateCommand)

type submit func(string, db.JobCommand) db.StateResult

var interactive func(submit) []string

var at = time.Date(2026, 11, 4, 12, 0, 0, 0, time.UTC)

func TestWriteHistory(t *testing.T) {
	q, err := db.NewDB(filepath.Join(t.TempDir(), "writer.db"))
	require.NoError(t, err)
	defer q.Close()
	f := history{Version: db.CurrentCommandVersion}
	apply := func(id string, job db.JobCommand) db.StateResult {
		t.Helper()
		cmd := db.StateCommand{RequestID: id, At: at, Job: &job}
		if observe != nil {
			observe(&cmd)
		}
		data, err := encodeStateProposal(db.Command{Type: db.CmdState, Version: cmd.CommandVersion(), State: &cmd})
		require.NoError(t, err)
		entry := commit.Entry{Index: uint64(len(f.Entries) + 1), Data: data}
		applied := q.ApplyEntries([]commit.Entry{entry})
		require.NoError(t, applied.Error)
		require.Len(t, applied.StateResults, 1)
		result := applied.StateResults[0]
		f.Entries = append(f.Entries, entry)
		f.Results = append(f.Results, result)
		return result
	}
	ok := func(id string, job db.JobCommand) db.StateResult {
		t.Helper()
		result := apply(id, job)
		require.NoError(t, result.Err(), id)
		return result
	}
	ok("tenant", db.JobCommand{PutTenant: &db.PutJobTenant{Tenant: db.JobTenant{ID: "t"}}})
	ok("resource", db.JobCommand{PutResource: &db.PutJobResource{Spec: db.ResourceSpec{ID: "bus", Duplex: "half", Capacity: 1}}})
	ok("grant", db.JobCommand{Grant: &db.PutResourceGrant{Grant: db.ResourceGrant{TenantID: "t", ResourceID: "bus", Allowed: true}}})
	ok("binding", db.JobCommand{PutBinding: &db.PutJobBinding{Binding: db.JobBinding{TenantID: "t", ID: "driver", Driver: "test", DriverVersion: "1"}}})
	ok("definition", db.JobCommand{PutDefinition: &db.PutJobDefinition{Definition: db.JobDefinition{
		TenantID: "t", ID: "job", Runtime: db.StepRuntime, Handler: "test", HandlerVersion: "1", BindingID: "driver", Resources: []string{"bus"},
	}}})
	for _, id := range []string{"reading", "next"} {
		ok("launch-"+id, db.JobCommand{Launch: &db.LaunchJob{TenantID: "t", RunID: id, DefinitionID: "job", DefinitionRevision: 1}})
	}
	owner := db.JobOwner{TenantID: "t", RunID: "reading", AttemptID: "one", OwnerID: "worker"}
	first := db.JobCommand{Claim: &db.ClaimJob{JobOwner: owner, LeaseUntil: at.Add(time.Minute)}}
	claim := ok("first", first)
	other := db.JobOwner{TenantID: "t", RunID: "next", AttemptID: "two", OwnerID: "other-worker"}
	second := db.JobCommand{Claim: &db.ClaimJob{JobOwner: other, LeaseUntil: at.Add(time.Minute)}}
	denied := apply("busy", second)
	require.ErrorContains(t, denied.Err(), "resource_busy")
	ok("read", db.JobCommand{Advance: &db.AdvanceJob{JobOwner: owner, Kind: db.JobDoAction, Operation: "read", Input: []byte("meter")}})
	ok("event", db.JobCommand{Signal: &db.SignalJob{TenantID: "t", RunID: "reading", EventID: "done", Key: "ack", Data: []byte("yes")}})
	var snapshot bytes.Buffer
	f.Snapshot.Index = q.LastAppliedIndex()
	require.NoError(t, q.SnapshotAt(&snapshot, f.Snapshot.Index))
	f.Snapshot.Data = snapshot.Bytes()

	require.Equal(t, claim, ok("first", first))
	ok("reported", db.JobCommand{CompleteAction: &db.CompleteJobAction{JobOwner: owner, Sequence: 1, Status: db.EffectSucceeded, Result: []byte("42")}})
	ok("wait", db.JobCommand{Advance: &db.AdvanceJob{JobOwner: owner, ExpectedStep: 1, Kind: db.JobWait, WaitKey: "ack"}})
	ok("finish", db.JobCommand{Advance: &db.AdvanceJob{JobOwner: owner, ExpectedStep: 2, EventID: "done", Kind: db.JobComplete, Status: db.JobSucceeded, Quiescent: true}})
	require.Equal(t, denied, apply("busy", second))
	ok("second", second)
	ok("purge", db.JobCommand{Purge: &db.PurgeJob{TenantID: "t", RunID: "reading", ExpectedStep: 3, FinishedBefore: at, Actor: "operator", Reason: "retire"}})
	compact := db.JobCommand{CompactReceipts: &db.CompactJobReceipts{TenantID: "t", RunID: "reading", ExpectedStep: 3, Actor: "operator", Reason: "retire", BatchSize: 1}}
	partial := ok("one", compact)
	require.False(t, partial.Job.ReceiptCompaction.Complete)
	require.Equal(t, partial, ok("one", compact))
	compact.CompactReceipts.BatchSize = 128
	require.True(t, ok("all", compact).Job.ReceiptCompaction.Complete)
	require.True(t, apply("first", first).Compacted)
	require.ErrorContains(t, apply("first", second).Err(), "request_conflict")
	remaining := []string{"next"}
	if interactive != nil {
		remaining = append(remaining, interactive(ok)...)
	}
	for _, id := range remaining {
		run, err := q.GetJobRun("t", id)
		require.NoError(t, err)
		f.FinalRuns = append(f.FinalRuns, run)
	}

	// Full and compacted receipts differ. Ask the original writer to answer
	// every retry after compaction, including the rejected competitor.
	for _, entry := range f.Entries {
		entry.Index = q.LastAppliedIndex() + 1
		applied := q.ApplyEntries([]commit.Entry{entry})
		require.NoError(t, applied.Error)
		require.Len(t, applied.StateResults, 1)
		f.Retries = append(f.Retries, applied.StateResults[0])
	}
	var encoded bytes.Buffer
	z, err := gzip.NewWriterLevel(&encoded, gzip.BestCompression)
	require.NoError(t, err)
	require.NoError(t, gob.NewEncoder(z).Encode(f))
	require.NoError(t, z.Close())
	text := base64.StdEncoding.EncodeToString(encoded.Bytes())
	var out bytes.Buffer
	for len(text) > 0 {
		n := min(96, len(text))
		out.WriteString(text[:n])
		out.WriteByte('\n')
		text = text[n:]
	}
	require.NoError(t, os.WriteFile(os.Getenv("REPLAY_FIXTURE"), out.Bytes(), 0644))
}
