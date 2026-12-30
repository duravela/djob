package jobs

import (
	"context"
	"encoding/json"
	"testing"
	"testing/synctest"
	"time"

	"github.com/duravela/djob/pkg/db"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/duravela/djob/sdk/go/handlers"
	"github.com/stretchr/testify/require"
)

func TestOperationDecisionBudgetPreservesPendingSubmission(t *testing.T) {
	b := newBackend(t)
	launchOperation(t, b, handlers.OperationInput{Timeout: time.Hour}, db.JobBinding{Driver: "test"})
	launch(t, b, "t", "report", "parent")
	state(t, b, db.JobCommand{Control: &db.ControlJob{
		TenantID: "t", RunID: "parent", Actor: "controller",
		Change: djob.JobControlChange{Dependency: &djob.DependencyRequest{RunID: "r"}},
	}})

	receipt := []byte(`{"id":"op-1","status":"pending"}`)
	var calls []string
	registry := handlers.Builtins()
	registry.Drivers[Version{Name: "test", Version: "1"}] = func(db.JobRun) (Driver, error) {
		return &testDriver{execute: func(_ context.Context, a Action) Effect {
			calls = append(calls, a.Operation)
			return Effect{Status: db.EffectSucceeded, Data: receipt}
		}}, nil
	}
	// Exhaust the attempt after the provider accepts the submission but
	// before the handler can checkpoint its operation ID.
	result, err := worker(t, b, Config{MaxDecisions: 1}, registry).Execute(t.Context(), "t", "r")
	require.NoError(t, err)
	require.Equal(t, db.JobUnknown, result.Run.Status)
	require.Empty(t, result.Run.OwnerID)

	b.restart(t)
	action, err := b.GetJobAction("t", "r", 1)
	require.NoError(t, err)
	require.Equal(t, db.EffectSucceeded, action.Status)
	require.Equal(t, receipt, action.Result)
	_, err = worker(t, b, Config{}, registry).Execute(t.Context(), "t", "r")
	require.ErrorContains(t, err, "not_ready")
	require.Equal(t, []string{"submit"}, calls)
	parent, err := b.GetJobView("t", "parent")
	require.NoError(t, err)
	require.Equal(t, db.JobWaiting, parent.Run.Status)
	require.Nil(t, parent.Event)

	state(t, b, db.JobCommand{Resolve: &db.ResolveJob{
		TenantID: "t", RunID: "r", ExpectedStep: result.Run.Step,
		Actor: "operator", Reason: "verified op-1 completed", Status: db.JobSucceeded, Result: []byte("report"),
	}})
	parent, err = b.GetJobView("t", "parent")
	require.NoError(t, err)
	require.Equal(t, db.JobReady, parent.Run.Status)
	completion, err := djob.DecodeJobDependency(parent.Event)
	require.NoError(t, err)
	require.Equal(t, "r", completion.RunID)
	require.Equal(t, db.JobSucceeded, completion.Status)
	require.Equal(t, []byte("report"), completion.Result)
}

func TestOperationDecisionBudgetAfterHeldWait(t *testing.T) {
	b := newBackend(t)
	launchOperation(t, b, handlers.OperationInput{Timeout: time.Hour}, db.JobBinding{Driver: "test", Resources: []string{"slot"}})
	// A queued hint wakes the held wait immediately. The submission receipt
	// is now in the checkpoint and there is no pending driver action.
	state(t, b, db.JobCommand{Signal: &db.SignalJob{
		TenantID: "t", RunID: "r", EventID: "hint", Key: handlers.OperationKey("op-1"),
	}})
	registry := handlers.Builtins()
	registry.Drivers[Version{Name: "test", Version: "1"}] = func(db.JobRun) (Driver, error) {
		return &testDriver{execute: func(_ context.Context, a Action) Effect {
			require.Equal(t, "submit", a.Operation)
			return Effect{Status: db.EffectSucceeded, Data: []byte(`{"id":"op-1","status":"pending"}`)}
		}}, nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	result, err := worker(t, b, Config{MaxDecisions: 2}, registry).Execute(ctx, "t", "r")
	require.NoError(t, err)
	require.Equal(t, db.JobUnknown, result.Run.Status)
	require.EqualValues(t, 1, result.Run.ActionCount)
	var checkpoint handlers.OperationState
	require.NoError(t, json.Unmarshal(result.Run.State, &checkpoint))
	require.Equal(t, "op-1", checkpoint.ID)
}

func TestOperationDecisionBudgetKnownSubmissionFailure(t *testing.T) {
	b := newBackend(t)
	launchOperation(t, b, handlers.OperationInput{Timeout: time.Hour}, db.JobBinding{Driver: "test"})
	registry := handlers.Builtins()
	registry.Drivers[Version{Name: "test", Version: "1"}] = func(db.JobRun) (Driver, error) {
		return &testDriver{execute: func(context.Context, Action) Effect {
			return Effect{Status: db.EffectFailed, Error: "rejected before acceptance"}
		}}, nil
	}
	result, err := worker(t, b, Config{MaxDecisions: 1}, registry).Execute(t.Context(), "t", "r")
	require.NoError(t, err)
	require.Equal(t, db.JobFailed, result.Run.Status)
	action, err := b.GetJobAction("t", "r", 1)
	require.NoError(t, err)
	require.Equal(t, db.EffectFailed, action.Status)
}

func TestOperationPausedDeadlineDoesNotAuthorizeCleanupIO(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newBackend(t)
		launchOperation(t, b, handlers.OperationInput{
			Timeout: 15 * time.Second, CancelOnTimeout: true,
		}, db.JobBinding{Driver: "test", Resources: []string{"slot"}})
		var calls []string
		registry := handlers.Builtins()
		registry.Drivers[Version{Name: "test", Version: "1"}] = func(db.JobRun) (Driver, error) {
			return &testDriver{execute: func(_ context.Context, a Action) Effect {
				calls = append(calls, a.Operation)
				return Effect{Status: db.EffectSucceeded, Data: []byte(`{"id":"op-1","status":"pending"}`)}
			}}, nil
		}
		w := worker(t, b, Config{PollInterval: time.Second}, registry)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, err := w.Execute(ctx, "t", "r")
			done <- err
		}()
		read := func() *db.JobRun {
			t.Helper()
			synctest.Wait()
			r, err := b.GetJobRun("t", "r")
			require.NoError(t, err)
			return r
		}
		waiting := read()
		require.Equal(t, db.JobWaiting, waiting.Status)
		state(t, b, db.JobCommand{Control: &db.ControlJob{
			TenantID: "t", RunID: "r", Actor: "a", Change: djob.JobControlChange{Pause: true},
		}})
		time.Sleep(35 * time.Second) // Beyond the operation deadline and initial worker lease.
		paused := read()
		require.Equal(t, db.JobPaused, paused.Status)
		require.Equal(t, waiting.WakeAt, paused.WakeAt)
		require.True(t, paused.LeaseUntil.After(waiting.LeaseUntil))
		require.Equal(t, []string{"submit"}, calls)
		slot, err := b.GetJobResource("slot")
		require.NoError(t, err)
		require.Equal(t, db.ResourceOwned, slot.State)
		require.Equal(t, paused.AttemptID, slot.AttemptID)

		state(t, b, db.JobCommand{Control: &db.ControlJob{
			TenantID: "t", RunID: "r", Actor: "a", Change: djob.JobControlChange{ExpectedRevision: 1, Resume: true},
		}})
		require.NoError(t, <-done)
		require.Equal(t, []string{"submit", "cancel", "reconcile"}, calls)
		require.Equal(t, db.JobUnknown, read().Status)
	})
}
