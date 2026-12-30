package scheduler

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/db"
	"github.com/duravela/djob/pkg/executor/fake"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/stretchr/testify/require"
)

func governedDeletion(t *testing.T, f *runtimeFixture, id string, stamp time.Time) (db.StateCommand, *db.JobDeletion) {
	t.Helper()
	if _, err := f.backend.GetJobTenant("tenant"); err != nil {
		f.state(db.StateCommand{Job: &db.JobCommand{PutTenant: &db.PutJobTenant{Tenant: db.JobTenant{ID: "tenant"}}}})
	}
	if _, err := f.backend.GetJobDefinition("tenant", "work"); err != nil {
		f.state(db.StateCommand{Job: &db.JobCommand{PutDefinition: &db.PutJobDefinition{Definition: db.JobDefinition{TenantID: "tenant", ID: "work", Runtime: db.StepRuntime, Handler: "sha256", HandlerVersion: "1"}}}})
	}
	f.state(db.StateCommand{JobObservedAt: stamp, Job: &db.JobCommand{Launch: &db.LaunchJob{TenantID: "tenant", RunID: id, DefinitionID: "work", DefinitionRevision: 1}}})
	launch := f.backend.commands[len(f.backend.commands)-1]
	f.state(db.StateCommand{JobObservedAt: stamp, Job: &db.JobCommand{Cancel: &db.CancelJob{TenantID: "tenant", RunID: id}}})
	d := f.state(db.StateCommand{JobObservedAt: stamp, Job: &db.JobCommand{Purge: &db.PurgeJob{TenantID: "tenant", RunID: id, FinishedBefore: time.Now().UTC(), Actor: "operator", Reason: "application history complete"}}}).Job.Deletion
	require.True(t, d.CleanupComplete)
	require.Equal(t, stamp, d.ReceiptRetentionFrom)
	return launch, d
}

func TestAutomaticReceiptRetentionRecoversCapacityAndPreservesRetryIdentity(t *testing.T) {
	f := newRuntime(t, fake.Options{})
	ctx := context.Background()
	f.state(db.StateCommand{Job: &db.JobCommand{PutTenant: &db.PutJobTenant{Tenant: db.JobTenant{ID: "tenant"}}}})
	p := djob.DefaultJobLifecyclePolicy()
	p.MaxTenantHistoryBytes = 24 << 10
	f.state(db.StateCommand{Job: &db.JobCommand{Lifecycle: &db.LifecycleJob{TenantID: "tenant", Actor: "ops", Change: djob.JobLifecycleChange{Policy: &p, Reason: "limit history"}}}})
	stamp := time.Now().UTC().Add(time.Hour)
	launch, d := governedDeletion(t, f, "one", stamp)
	charged := func() uint64 {
		u, err := f.backend.GetJobLifecycleUsage("tenant")
		require.NoError(t, err)
		return u.HistoryBytes
	}
	require.Equal(t, p.MaxTenantHistoryBytes, charged())
	next := db.StateCommand{At: stamp, JobObservedAt: stamp, RequestID: "admission-refusal", Job: &db.JobCommand{Launch: &db.LaunchJob{TenantID: "tenant", RunID: "next", DefinitionID: "work", DefinitionRevision: 1}}}
	refused, err := f.backend.ProposeStateCommand(ctx, next)
	require.Error(t, err)
	require.Equal(t, "lifecycle_limit", refused.Rejection.Code)
	leader := true
	newWorker := func(cfg JobRetentionConfig) *JobRetention {
		m, err := NewJobRetention(cfg, f.backend, func() bool { return leader })
		require.NoError(t, err)
		return m
	}
	disabled := newWorker(JobRetentionConfig{})
	stats, err := disabled.Tick(ctx, stamp.Add(30*24*time.Hour))
	require.NoError(t, err)
	require.Zero(t, stats.ReceiptBatches)
	full, err := f.backend.ProposeStateCommand(ctx, launch)
	require.NoError(t, err)
	require.NotNil(t, full.Job.Run.Lifecycle)

	var sweeps []JobReceiptSweep
	worker := newWorker(JobRetentionConfig{ReceiptKeepFor: time.Hour, BatchSize: 1, DeleteBatchSize: 1, OnReceiptSweep: func(s JobReceiptSweep) { sweeps = append(sweeps, s) }})
	due := d.ReceiptRetentionFrom.Add(time.Hour)
	stats, err = worker.Tick(ctx, due.Add(-time.Nanosecond))
	require.NoError(t, err)
	require.Zero(t, stats.ReceiptBatches)
	require.Equal(t, JobReceiptSweep{At: due.Add(-time.Nanosecond), Retained: 1}, sweeps[0])
	leader = false
	stats, err = worker.Tick(ctx, due)
	require.NoError(t, err)
	require.Zero(t, stats.ReceiptBatches)
	require.Len(t, sweeps, 1)
	leader = true
	f.backend.loseAck.Store(true)
	stats, err = worker.Tick(ctx, due)
	require.NoError(t, err)
	require.Equal(t, 1, stats.ReceiptBatches)
	require.Zero(t, stats.ReceiptsCompleted)
	require.Equal(t, JobReceiptSweep{At: due, Retained: 1, Eligible: 1}, sweeps[1])
	commands := f.backend.commands
	require.Equal(t, commands[len(commands)-2], commands[len(commands)-1])
	require.Equal(t, p.MaxTenantHistoryBytes, charged(), "partial compaction must keep its full charge")

	var snapshot bytes.Buffer
	require.NoError(t, f.backend.Snapshot(&snapshot))
	restarted := newRuntime(t, fake.Options{})
	require.NoError(t, restarted.backend.Restore(&snapshot))
	restarted.backend.index = restarted.backend.LastAppliedIndex()
	f = restarted
	// A replacement leader without opt-in still finishes authorized work.
	stats, err = newWorker(JobRetentionConfig{DeleteBatchSize: 1}).Tick(ctx, due.Add(time.Second))
	require.NoError(t, err)
	require.Equal(t, 1, stats.ReceiptsCompleted)
	require.Zero(t, charged())
	progress, err := f.backend.GetJobReceiptCompaction("tenant", "one")
	require.NoError(t, err)
	require.Equal(t, "djob/retention", progress.Actor)
	require.Equal(t, due, progress.StartedAt)
	require.EqualValues(t, 2, progress.ReceiptsCompacted)
	replay, err := f.backend.ProposeStateCommand(ctx, launch)
	require.Error(t, err)
	require.True(t, replay.Compacted)
	require.Equal(t, full.Fingerprint, replay.Fingerprint)
	require.Equal(t, full.Job.Run.ID, replay.Job.Run.ID)
	require.Equal(t, full.Job.Run.Status, replay.Job.Run.Status)
	require.Nil(t, replay.Job.Run.Lifecycle)
	rejected, err := f.backend.ProposeStateCommand(ctx, next)
	require.Error(t, err)
	require.Equal(t, refused, rejected, "an old refusal survives quota recovery")
	next.RequestID = "fresh-admission"
	_, err = f.backend.ProposeStateCommand(ctx, next)
	require.NoError(t, err)
}

type unavailableDiscovery struct{ *runtimeBackend }

func (unavailableDiscovery) ListJobReceiptRetentionCandidates(time.Time, db.JobReceiptRetentionCursor, int) (db.JobReceiptRetentionPage, error) {
	return db.JobReceiptRetentionPage{}, errors.New("discovery unavailable")
}

func TestAutomaticReceiptRetentionPagesAndFailureIsolation(t *testing.T) {
	f := newRuntime(t, fake.Options{})
	ctx := context.Background()
	leader := func() bool { return true }
	_, err := NewJobRetention(JobRetentionConfig{ReceiptKeepFor: -1}, f.backend, leader)
	require.Error(t, err)
	legacy := struct{ JobRetentionBackend }{f.backend}
	_, err = NewJobRetention(JobRetentionConfig{}, legacy, leader)
	require.NoError(t, err)
	_, err = NewJobRetention(JobRetentionConfig{ReceiptKeepFor: time.Hour}, legacy, leader)
	require.Error(t, err)
	stamp := time.Now().UTC().Add(time.Hour)
	governedDeletion(t, f, "a", stamp.Add(time.Hour))
	governedDeletion(t, f, "b", stamp)
	var sweeps []JobReceiptSweep
	cfg := JobRetentionConfig{BatchSize: 1, DeleteBatchSize: 1, ReceiptKeepFor: time.Hour, OnReceiptSweep: func(s JobReceiptSweep) { sweeps = append(sweeps, s) }}
	m, err := NewJobRetention(cfg, f.backend, leader)
	require.NoError(t, err)
	due := stamp.Add(time.Hour)
	stats, err := m.Tick(ctx, due)
	require.NoError(t, err)
	require.Zero(t, stats.ReceiptBatches, "the ineligible first key consumes the scan budget")
	require.Empty(t, sweeps)
	governedDeletion(t, f, "c", stamp)
	stats, err = m.Tick(ctx, due)
	require.NoError(t, err)
	require.Equal(t, 1, stats.ReceiptBatches)
	require.Equal(t, []JobReceiptSweep{{At: due, Retained: 2, Eligible: 1}}, sweeps, "newer keys cannot postpone the end of a pass")
	broken, err := NewJobRetention(cfg, unavailableDiscovery{f.backend}, leader)
	require.NoError(t, err)
	stats, err = broken.Tick(ctx, due)
	require.ErrorContains(t, err, "discovery unavailable")
	require.Equal(t, 1, stats.ReceiptsCompleted, "discovery failures cannot block a committed compaction")
	for range 6 {
		stats, err = m.Tick(ctx, due)
		require.NoError(t, err)
		require.LessOrEqual(t, stats.ReceiptBatches, 1)
	}
	for _, id := range []string{"b", "c"} {
		c, err := f.backend.GetJobReceiptCompaction("tenant", id)
		require.NoError(t, err)
		require.True(t, c.Complete)
	}
	_, err = f.backend.GetJobReceiptCompaction("tenant", "a")
	require.Error(t, err)
}
