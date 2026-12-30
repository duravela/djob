package scheduler

import (
	"testing"
	"time"

	"github.com/duravela/djob/pkg/db"
	"github.com/duravela/djob/pkg/executor/fake"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/stretchr/testify/require"
)

func TestTriggerLifecycleHistoryDefersWholeBatchBeforeProposal(t *testing.T) {
	f := newRuntime(t, fake.Options{})
	at := time.Now().UTC()
	seedGenericTrigger(t, f, genericTriggerDefinition(at))
	b := &retiringTriggerBackend{runtimeBackend: f.backend}
	m, err := NewJobTriggerMaterializer(MaterializerConfig{}, b, func() bool { return true })
	require.NoError(t, err)
	var revision uint64
	setPolicy := func(p djob.JobLifecyclePolicy) {
		t.Helper()
		f.state(db.StateCommand{Job: &db.JobCommand{Lifecycle: &db.LifecycleJob{
			TenantID: "tenant", Actor: "operator",
			Change: djob.JobLifecycleChange{Policy: &p, ExpectedRevision: revision, Reason: "limit calendar history"},
		}}})
		revision++
	}
	p := djob.DefaultJobLifecyclePolicy()
	setPolicy(p)
	stats, err := m.Tick(t.Context(), at.Add(time.Second))
	require.NoError(t, err)
	require.Equal(t, 1, stats.Created)
	usage, err := b.GetJobLifecycleUsage("tenant")
	require.NoError(t, err)
	charge := usage.HistoryBytes
	require.Positive(t, charge)

	// Lower the per-run ceiling after the capacity check. The FSM rejects
	// the stale batch once, then preflight avoids repeated Raft proposals.
	due := at.Add(3 * time.Minute)
	p.MaxHistoryBytes = charge - 1
	b.afterCapacity = func() { setPolicy(p) }
	stats, err = m.Tick(t.Context(), due)
	require.NoError(t, err)
	require.Zero(t, stats.Created)
	require.Equal(t, 1, stats.Deferred)

	checkDeferred := func(wantCapacity int) {
		t.Helper()
		capacity, err := b.JobTriggerCapacity("tenant", "trigger")
		require.NoError(t, err)
		require.Equal(t, wantCapacity, capacity)
		before := len(b.commands)
		for range 4 {
			stats, err := m.Tick(t.Context(), due)
			require.NoError(t, err)
			require.Zero(t, stats.Created)
		}
		require.Len(t, b.commands, before)
	}
	checkDeferred(0)
	// A calendar launch costs one run. Its claim costs another full
	// run envelope, and exact capacity would expire that claim immediately.
	p.MaxHistoryBytes = charge
	setPolicy(p)
	checkDeferred(0)
	p.MaxHistoryBytes = 2 * charge
	setPolicy(p)
	checkDeferred(0)
	p.MaxHistoryBytes++
	p.MaxTenantHistoryBytes = charge + 1
	setPolicy(p)
	checkDeferred(0)
	p.MaxTenantHistoryBytes = 4*charge - 1
	setPolicy(p)
	checkDeferred(2)

	// The three outstanding occurrences fit exactly. None were skipped.
	p.MaxTenantHistoryBytes++
	setPolicy(p)
	created := 0
	for range 2 {
		stats, err = m.Tick(t.Context(), due)
		require.NoError(t, err)
		created += stats.Created
	}
	require.Equal(t, 3, created)
	usage, err = b.GetJobLifecycleUsage("tenant")
	require.NoError(t, err)
	require.Equal(t, p.MaxTenantHistoryBytes, usage.HistoryBytes)
}
