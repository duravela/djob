package jobs

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/duravela/djob/pkg/db"
	"github.com/duravela/djob/sdk/go/handlers"
	"github.com/stretchr/testify/require"
)

func actionProposals(b *testBackend, id string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := 0
	for _, c := range b.commands {
		if c.Job != nil && c.Job.Advance != nil && c.Job.Advance.RunID == id && c.Job.Advance.Kind == db.JobDoAction {
			n++
		}
	}
	return n
}

func TestResourceRateClearDuringActionDeferral(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		b, reg := rateWorkerFixture(t, db.ResourceRatePolicy{ActionInterval: time.Hour, ActionBurst: 1}, func(v View) (Decision, error) {
			if v.Run.ActionCount == 2 {
				return Decision{Kind: db.JobComplete, Status: db.JobSucceeded}, nil
			}
			return Decision{Kind: db.JobDoAction, Operation: "do"}, nil
		}, &calls)
		w := worker(t, b, Config{PollInterval: 100 * time.Millisecond, MaxDecisions: 4}, reg)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		done := make(chan error, 1)
		go func() { _, err := w.Execute(ctx, "t", "r"); done <- err }()
		synctest.Wait()
		time.Sleep(time.Second)
		synctest.Wait()
		// The second action was rejected. Polling while throttled must not
		// spend more handler decisions or submit further proposals.
		require.Equal(t, 2, actionProposals(b, "r"))
		require.EqualValues(t, 1, calls.Load())
		before, err := b.GetJobResource("pool")
		require.NoError(t, err)
		require.True(t, before.ActionNextAt.After(time.Now()))
		state(t, b, db.JobCommand{SetRate: &db.SetResourceRate{
			ResourceID: "pool", ExpectedRevision: before.Revision, Actor: "ops", Reason: "remove throttle",
		}})
		require.NoError(t, <-done)
		run, err := b.GetJobRun("t", "r")
		require.NoError(t, err)
		require.Equal(t, db.JobSucceeded, run.Status)
		require.EqualValues(t, 1, run.AttemptCount)
		require.EqualValues(t, 2, calls.Load())
		require.Equal(t, 3, actionProposals(b, "r"))
		require.True(t, run.LastTransition.Before(before.ActionNextAt))
		after, err := b.GetJobResource("pool")
		require.NoError(t, err)
		require.Equal(t, before.ActionFullAt, after.ActionFullAt, "clearing retains debt for reactivation")
		require.Empty(t, after.Reservations())
	})
}

func TestResourceRateFirstSubmitExpiresBeforeRefill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		b, reg := rateWorkerFixture(t, db.ResourceRatePolicy{ActionInterval: time.Hour, ActionBurst: 1}, oneAction, &calls)
		// An unrelated job spends the sole credit on the same logical pool.
		first, err := worker(t, b, Config{}, reg).Execute(t.Context(), "t", "r")
		require.NoError(t, err)
		require.Equal(t, db.JobSucceeded, first.Run.Status)
		before, err := b.GetJobResource("pool")
		require.NoError(t, err)
		cfg := handlers.OperationInput{Timeout: time.Second, CancelOnTimeout: true}
		input, err := json.Marshal(cfg)
		require.NoError(t, err)
		state(t, b, db.JobCommand{PutDefinition: &db.PutJobDefinition{Definition: db.JobDefinition{
			TenantID: "t", ID: "report", GroupID: "g", Runtime: db.StepRuntime, BindingID: "backend",
			Handler: "operation", HandlerVersion: "1", Input: input,
		}}})
		launch(t, b, "t", "report", "limited")
		op := handlers.Builtins()
		op.Drivers = reg.Drivers
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		result, err := worker(t, b, Config{PollInterval: 100 * time.Millisecond, MaxDecisions: 2}, op).Execute(ctx, "t", "limited")
		require.NoError(t, err)
		run := result.Run
		require.Equal(t, db.JobFailed, run.Status)
		require.Contains(t, run.Error, "deadline elapsed before submission")
		require.False(t, run.LastTransition.Before(run.CreatedAt.Add(cfg.Timeout)))
		require.True(t, run.LastTransition.Before(before.ActionNextAt))
		require.Zero(t, run.ActionCount)
		require.Equal(t, 1, actionProposals(b, "limited"), "only the rejected initial submit reaches the FSM")
		require.EqualValues(t, 1, calls.Load(), "the timed-out operation must not invoke submit or cancel")
		after, err := b.GetJobResource("pool")
		require.NoError(t, err)
		require.Equal(t, before.ActionFullAt, after.ActionFullAt)
		require.Empty(t, after.Reservations())
	})
}
