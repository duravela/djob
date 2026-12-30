package store

import (
	"testing"
	"time"

	"github.com/duravela/djob/pkg/commit"
	"github.com/duravela/djob/pkg/db"
	"github.com/stretchr/testify/require"
)

func TestJobDiagnosticsCommittedSnapshotAndStop(t *testing.T) {
	s, proposals, commits := newTestJobQueue(t)
	at := time.Now().UTC()
	read := func() (db.JobDiagnosticsPage, error) { return s.JobDiagnostics("t", "", nil, 1, false, at) }
	proposal := proposeStateAsync(s, t.Context(), db.StateCommand{
		RequestID: "tenant", At: at, Job: &db.JobCommand{PutTenant: &db.PutJobTenant{Tenant: db.JobTenant{ID: "t"}}},
	})
	payload := receiveProposal(t, proposals)
	_, err := read()
	require.Error(t, err, "uncommitted proposal must be invisible")
	applyCommit(t, commits, &commit.Commit{Entries: []commit.Entry{{Index: 1, Data: payload}}})
	require.NoError(t, receiveStateReply(t, proposal).err)
	page, err := read()
	require.NoError(t, err)
	require.EqualValues(t, 1, page.AppliedIndex)
	require.Equal(t, at, page.ObservedAt)
	require.Empty(t, page.Runs)
	require.Empty(t, proposals, "diagnostics must not issue any proposal")
	s.Stop()
	_, err = read()
	require.Error(t, err)
}
