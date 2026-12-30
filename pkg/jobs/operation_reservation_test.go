package jobs

import (
	"context"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/db"
	"github.com/duravela/djob/sdk/go/handlers"
	"github.com/stretchr/testify/require"
)

// Reattachment is a new attempt on the same allocation. Both the original
// hold deadline and the independent action budget survive a process restart.
func TestOperationReservationRestartUnderMaintenanceAndRates(t *testing.T) {
	b := newBackend(t)
	prepareOperation(t, b, handlers.OperationInput{ReserveOnWait: true, Timeout: time.Hour}, db.JobBinding{Driver: "test", Resources: []string{"pool"}})
	state(t, b, db.JobCommand{PutResource: &db.PutJobResource{ExpectedRevision: 1, Spec: db.ResourceSpec{ID: "pool", Duplex: "none", Capacity: 1}}})
	const interval = 1200 * time.Millisecond
	state(t, b, db.JobCommand{SetRate: &db.SetResourceRate{ResourceID: "pool", ExpectedRevision: 2, Actor: "ops", Reason: "constrained service", Policy: db.ResourceRatePolicy{ClaimInterval: time.Hour, ClaimBurst: 1, ActionInterval: interval, ActionBurst: 1}}})
	launch(t, b, "t", "report", "r")
	var operations, attempts, cleanup []string
	registry := handlers.Builtins()
	registry.Drivers[Version{Name: "test", Version: "1"}] = func(run db.JobRun) (Driver, error) {
		require.Nil(t, run.Reservation)
		require.False(t, run.Definition.ReservationProfile)
		return &testDriver{execute: func(ctx context.Context, a Action) Effect {
			operations = append(operations, a.Operation)
			attempts = append(attempts, a.AttemptID)
			if a.Sequence > 1 {
				require.JSONEq(t, `{"id":"op-1"}`, string(a.Input))
			}
			if a.Sequence == 3 {
				return Effect{Status: db.EffectSucceeded, Data: []byte(`{"id":"op-1","status":"succeeded","result":"ZG9uZQ=="}`)}
			}
			return Effect{Status: db.EffectSucceeded, Data: []byte(`{"id":"op-1","status":"pending"}`)}
		}, quiet: func(context.Context) error { cleanup = append(cleanup, "quiet"); return nil },
			close: func(context.Context) error { cleanup = append(cleanup, "close"); return nil }}, nil
	}
	execute := func() Result {
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		r, err := worker(t, b, Config{PollInterval: 10 * time.Millisecond}, registry).Execute(ctx, "t", "r")
		require.NoError(t, err)
		return r
	}
	var heldAt, claimNext time.Time
	for i := range 2 {
		r := execute()
		require.True(t, r.Yielded)
		require.Equal(t, db.JobWaiting, r.Run.Status)
		require.Empty(t, r.Run.OwnerID)
		require.Empty(t, r.Run.AttemptID)
		require.NotNil(t, r.Run.Reservation)
		require.Equal(t, []uint64{1}, r.Run.Reservation.Epochs)
		require.Equal(t, "op-1", r.Run.Reservation.OperationID)
		require.NotNil(t, r.Run.Lifecycle)
		pool, err := b.GetJobResource("pool")
		require.NoError(t, err)
		require.Equal(t, db.ResourceReserved, pool.State)
		require.Empty(t, pool.OwnerID)
		require.True(t, pool.LeaseUntil.IsZero())
		require.False(t, pool.CanClaim())
		if i == 0 {
			heldAt = r.Run.Lifecycle.HeldAt
			claimNext = pool.ClaimNextAt
			require.False(t, heldAt.IsZero())
			require.True(t, claimNext.After(heldAt))
			state(t, b, db.JobCommand{SetMaintenance: &db.SetResourceMaintenance{ResourceID: "pool", ExpectedRevision: 3, Hold: true, Actor: "ops", Reason: "drain"}})
		}
		require.Equal(t, heldAt, r.Run.Lifecycle.HeldAt)
		require.Equal(t, claimNext, pool.ClaimNextAt)
		require.Len(t, cleanup, 2*(i+1))
		b.restart(t)
		usage, err := b.GetJobLifecycleUsage("t")
		require.NoError(t, err)
		require.Zero(t, usage.Running)
		require.Equal(t, uint64(1), usage.HeldResources)
		state(t, b, db.JobCommand{Signal: &db.SignalJob{TenantID: "t", RunID: "r", EventID: []string{"check", "again"}[i], Key: handlers.OperationKey("op-1"), Data: []byte("untrusted")}})
		page, err := b.JobDiagnostics("t", "r", nil, 1, false, time.Now())
		require.NoError(t, err)
		require.Len(t, page.Runs, 1)
		d := page.Runs[0]
		require.Len(t, d.Resources, 1)
		require.True(t, d.Resources[0].Reserved)
		require.NotContains(t, d.Gates, "resource_maintenance")
		require.NotContains(t, d.Gates, "resource_busy")
		require.NotContains(t, d.Gates, "resource_rate_claim")
	}
	r := execute()
	require.Equal(t, db.JobSucceeded, r.Run.Status)
	require.Equal(t, "done", string(r.Run.Result))
	require.Nil(t, r.Run.Reservation)
	require.Equal(t, []string{"submit", "reconcile", "reconcile"}, operations)
	require.Equal(t, []string{"quiet", "close", "quiet", "close", "quiet", "close"}, cleanup)
	for i := 1; i < len(attempts); i++ {
		require.NotEqual(t, attempts[i-1], attempts[i])
		prev, err := b.GetJobAction("t", "r", uint64(i))
		require.NoError(t, err)
		next, err := b.GetJobAction("t", "r", uint64(i+1))
		require.NoError(t, err)
		require.GreaterOrEqual(t, next.AuthorizedAt.Sub(prev.AuthorizedAt), interval)
	}
	pool, err := b.GetJobResource("pool")
	require.NoError(t, err)
	require.Equal(t, uint64(1), pool.Epoch)
	require.Equal(t, claimNext, pool.ClaimNextAt)
	require.Empty(t, pool.Reservations())
	require.NotNil(t, pool.Maintenance)
	usage, err := b.GetJobLifecycleUsage("t")
	require.NoError(t, err)
	require.Zero(t, usage.Running)
	require.Zero(t, usage.HeldResources)
}
