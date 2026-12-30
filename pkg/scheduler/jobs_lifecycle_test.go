package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/db"
	"github.com/duravela/djob/pkg/executor/fake"
	"github.com/duravela/djob/pkg/store"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/stretchr/testify/require"
)

// The production controller must expose the same index as the FSM fixtures.
var _ JobLifecycleMaintenanceBackend = (*store.Store)(nil)

func lifecycleFixture(t *testing.T, p djob.JobLifecyclePolicy) *runtimeFixture {
	t.Helper()
	f := newRuntime(t, fake.Options{}, "bus")
	setupMaintenanceJobs(t, f)
	f.state(db.StateCommand{Job: &db.JobCommand{Lifecycle: &db.LifecycleJob{
		TenantID: "tenant", Actor: "operator",
		Change: djob.JobLifecycleChange{Policy: &p, Reason: "limit open work"},
	}}})
	return f
}

func TestLifecycleMaintenanceBoundsPausedWaitingAndReadyWork(t *testing.T) {
	policy := djob.DefaultJobLifecyclePolicy()
	policy.MaxLifetime = time.Minute
	f := lifecycleFixture(t, policy)
	for _, id := range []string{"paused", "ready", "waiting"} {
		run := f.state(db.StateCommand{Job: &db.JobCommand{Control: &db.ControlJob{
			TenantID: "tenant", RunID: id, Actor: "controller",
			Change: djob.JobControlChange{Launch: &djob.ControlledLaunch{
				DefinitionID: "generic", DefinitionRevision: 1, Paused: id == "paused",
			}},
		}}}).Job.Run
		require.NotNil(t, run.Lifecycle)
		if id == "waiting" {
			owner := db.JobOwner{TenantID: "tenant", RunID: id, AttemptID: "first", OwnerID: "worker"}
			f.state(db.StateCommand{Job: &db.JobCommand{Claim: &db.ClaimJob{JobOwner: owner, LeaseUntil: time.Now().Add(time.Minute)}}})
			// A wait without a timer appears only in the lifecycle index.
			f.state(db.StateCommand{Job: &db.JobCommand{Advance: &db.AdvanceJob{JobOwner: owner, Kind: db.JobWait, WaitKey: "again"}}})
		}
	}
	backend := &maintenanceBackend{runtimeBackend: f.backend}
	backend.lost.Store(true)
	leader := false
	var observations []DueWorkObservation
	m, err := NewJobMaintenance(JobMaintenanceConfig{
		BatchSize: 1, OnWoken: func(o DueWorkObservation) { observations = append(observations, o) },
	}, backend, func() bool { return leader })
	require.NoError(t, err)
	due := time.Now().UTC().Add(2 * time.Minute)
	before := len(f.backend.commands)
	for i, want := range []int{0, 1, 0, 1, 1, 0} {
		leader = i != 0 && i != 2
		got, err := m.Tick(t.Context(), due)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	require.Empty(t, observations)
	commands := f.backend.commands[before:]
	require.Len(t, commands, 4)
	require.Equal(t, commands[0], commands[1], "the lost acknowledgement must replay the same proposal")
	for _, id := range []string{"paused", "ready", "waiting"} {
		run, err := f.backend.GetJobRun("tenant", id)
		require.NoError(t, err)
		require.True(t, run.Lifecycle.Stopped)
		require.Equal(t, db.JobCancelled, run.Status)
		require.Empty(t, run.OwnerID)
	}
}

func TestLifecycleMaintenanceRechecksOperatorExtension(t *testing.T) {
	policy := djob.DefaultJobLifecyclePolicy()
	policy.Class, policy.GrantDefinitionID, policy.MaxLifetime = "renewable", "generic", time.Minute
	f := lifecycleFixture(t, policy)
	run := f.state(db.StateCommand{Job: &db.JobCommand{Launch: &db.LaunchJob{
		TenantID: "tenant", RunID: "r", DefinitionID: "generic", DefinitionRevision: 1,
	}}}).Job.Run
	require.NotNil(t, run.Lifecycle)
	until := run.Lifecycle.Deadline
	b := &maintenanceBackend{runtimeBackend: f.backend, before: func(c db.StateCommand) {
		require.NotNil(t, c.Job.ExpireLifecycle)
		require.True(t, c.Job.ExpireLifecycle.Deadline.Equal(until))
		_, err := f.backend.ProposeStateCommand(context.Background(), db.StateCommand{
			At: until.Add(-time.Second), RequestID: "keep-running",
			Job: &db.JobCommand{Lifecycle: &db.LifecycleJob{
				TenantID: "tenant", RunID: "r", Actor: "operator",
				Change: djob.JobLifecycleChange{ExpectedRevision: run.Lifecycle.Revision, Extend: 30 * time.Second, Reason: "finish export"},
			}},
		})
		require.NoError(t, err)
	}}
	m, err := NewJobMaintenance(JobMaintenanceConfig{}, b, func() bool { return true })
	require.NoError(t, err)
	changed, err := m.Tick(t.Context(), until)
	require.NoError(t, err)
	require.Zero(t, changed)
	extended, err := b.GetJobRun("tenant", "r")
	require.NoError(t, err)
	require.True(t, extended.Lifecycle.Deadline.Equal(until.Add(30*time.Second)))
	require.False(t, extended.CancelRequested)
	changed, err = m.Tick(t.Context(), extended.Lifecycle.Deadline)
	require.NoError(t, err)
	require.Equal(t, 1, changed)
}

func TestLifecycleMaintenanceDoesNotReleaseInFlightAuthority(t *testing.T) {
	policy := djob.DefaultJobLifecyclePolicy()
	policy.MaxResourceHoldTime = 10 * time.Second
	f := lifecycleFixture(t, policy)
	f.state(db.StateCommand{Job: &db.JobCommand{Launch: &db.LaunchJob{
		TenantID: "tenant", RunID: "r", DefinitionID: "device", DefinitionRevision: 1,
	}}})
	owner := db.JobOwner{TenantID: "tenant", RunID: "r", AttemptID: "first", OwnerID: "worker"}
	lease := time.Now().UTC().Add(time.Minute)
	f.state(db.StateCommand{Job: &db.JobCommand{Claim: &db.ClaimJob{JobOwner: owner, LeaseUntil: lease}}})
	run := f.state(db.StateCommand{Job: &db.JobCommand{Advance: &db.AdvanceJob{
		JobOwner: owner, Kind: db.JobDoAction, Operation: "write",
	}}}).Job.Run
	require.NotNil(t, run.Lifecycle)
	m, err := NewJobMaintenance(JobMaintenanceConfig{}, f.backend, func() bool { return true })
	require.NoError(t, err)
	changed, err := m.Tick(t.Context(), run.Lifecycle.Deadline)
	require.NoError(t, err)
	require.Equal(t, 1, changed)
	stopped, err := f.backend.GetJobRun("tenant", "r")
	require.NoError(t, err)
	require.True(t, stopped.CancelRequested)
	require.Equal(t, owner.OwnerID, stopped.OwnerID)
	require.Equal(t, db.EffectAuthorized, stopped.PendingAction.Status)
	res, err := f.backend.GetJobResource("bus")
	require.NoError(t, err)
	require.Equal(t, db.ResourceOwned, res.State)

	// If the original worker is lost, only the lease sweeper fences it.
	changed, err = m.Tick(t.Context(), lease)
	require.NoError(t, err)
	require.Equal(t, 1, changed)
	lost, err := f.backend.GetJobRun("tenant", "r")
	require.NoError(t, err)
	require.Equal(t, db.JobUnknown, lost.Status)
	require.Equal(t, db.EffectUnknown, lost.PendingAction.Status)
	res, err = f.backend.GetJobResource("bus")
	require.NoError(t, err)
	require.Equal(t, db.ResourceBlocked, res.State)
	channel, err := f.backend.GetChannel("bus")
	require.NoError(t, err)
	require.Equal(t, db.ChannelBlocked, channel.State)
}
