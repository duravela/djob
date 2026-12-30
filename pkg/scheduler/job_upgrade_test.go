package scheduler

import (
	"bytes"
	"encoding/gob"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/commit"
	"github.com/duravela/djob/pkg/db"
	"github.com/duravela/djob/pkg/executor/fake"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/stretchr/testify/require"
)

// Replay an old queue without activating the current admission checks.
func TestJobMaintenanceUpgradesStrandedClaimsOnePageAtATime(t *testing.T) {
	f := newRuntime(t, fake.Options{}, "bus")
	setupMaintenanceJobs(t, f)
	at := time.Now().UTC()
	appendV28 := func(id string, job db.JobCommand) {
		t.Helper()
		cmd := db.StateCommand{At: at, JobObservedAt: at, Job: &job, RequestID: "old/" + id}
		var data bytes.Buffer
		require.NoError(t, gob.NewEncoder(&data).Encode(db.Command{Type: db.CmdState, Version: 28, State: &cmd}))
		f.backend.index++
		r := f.backend.ApplyEntries([]commit.Entry{{Index: f.backend.index, Data: data.Bytes()}})
		require.NoError(t, r.Error)
		require.Len(t, r.StateResults, 1)
		require.NoError(t, r.StateResults[0].Err())
	}
	start := func(id string) db.JobCommand {
		return db.JobCommand{Launch: &db.LaunchJob{TenantID: "tenant", RunID: id, DefinitionID: "generic", DefinitionRevision: 1}}
	}
	appendV28("a", start("a"))
	p := djob.DefaultJobLifecyclePolicy()
	p.MaxHistoryBytes = 24 << 10
	appendV28("policy", db.JobCommand{Lifecycle: &db.LifecycleJob{Actor: "operator", TenantID: "tenant", Change: djob.JobLifecycleChange{Reason: "legacy budget", Policy: &p}}})
	appendV28("b", start("b"))
	appendV28("c", start("c"))
	leader := true
	m, err := NewJobMaintenance(JobMaintenanceConfig{BatchSize: 1}, f.backend, func() bool { return leader })
	require.NoError(t, err)
	tick := func(want int) {
		t.Helper()
		changed, err := m.Tick(t.Context(), at)
		require.NoError(t, err)
		require.Equal(t, want, changed)
	}
	tick(0) // The first page contains one healthy grant.
	tick(1)
	leader = false
	tick(0)
	leader = true
	tick(0)
	tick(1)
	require.True(t, m.upgradeComplete)
	tick(0)
	for _, id := range []string{"a", "b", "c"} {
		run, err := f.backend.GetJobRun("tenant", id)
		require.NoError(t, err)
		if id == "a" {
			require.Equal(t, db.JobReady, run.Status)
			continue
		}
		require.Equal(t, db.JobCancelled, run.Status)
		require.Equal(t, "claim_budget", run.Lifecycle.ExpiryCause)
		require.Zero(t, run.AttemptCount)
	}
}
