package jobs

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/duravela/djob/pkg/db"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/duravela/djob/sdk/go/handlers"
	"github.com/stretchr/testify/require"
)

func governedOperation(t *testing.T, policy djob.JobLifecyclePolicy, resources ...string) *testBackend {
	t.Helper()
	b := newBackend(t)
	prepareOperation(t, b, handlers.OperationInput{Timeout: time.Hour}, db.JobBinding{Driver: "test", Resources: resources})
	state(t, b, db.JobCommand{Lifecycle: &db.LifecycleJob{
		TenantID: "t", Actor: "ops", Change: djob.JobLifecycleChange{Policy: &policy, Reason: "limit report jobs"},
	}})
	launch(t, b, "t", "report", "r")
	return b
}

func pendingOperation(context.Context, Action) Effect {
	return Effect{Status: db.EffectSucceeded, Data: []byte(`{"id":"op-1","status":"pending"}`)}
}

func TestLifecyclePausedWorkerStopsDespiteRenewals(t *testing.T) {
	for _, tc := range []struct {
		name      string
		quiesce   error
		wantState db.ResourceState
	}{
		{"verified cleanup", nil, db.ResourceAvailable},
		{"uncertain cleanup", errors.New("device still busy"), db.ResourceBlocked},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				policy := djob.DefaultJobLifecyclePolicy()
				policy.MaxPauseTime = 12 * time.Second
				b := governedOperation(t, policy, "slot")
				var events []string
				registry := handlers.Builtins()
				registry.Drivers[Version{Name: "test", Version: "1"}] = func(db.JobRun) (Driver, error) {
					return &testDriver{execute: func(ctx context.Context, a Action) Effect {
						events = append(events, a.Operation)
						return pendingOperation(ctx, a)
					}, quiet: func(context.Context) error {
						events = append(events, "quiesce")
						return tc.quiesce
					}, close: func(context.Context) error {
						events = append(events, "close")
						return nil
					}}, nil
				}
				w := worker(t, b, Config{PollInterval: time.Second}, registry)
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				defer cancel()
				done := make(chan error, 1)
				go func() {
					_, err := w.Execute(ctx, "t", "r")
					done <- err
				}()
				synctest.Wait()
				start, err := b.GetJobRun("t", "r")
				require.NoError(t, err)
				require.Equal(t, db.JobWaiting, start.Status)
				state(t, b, db.JobCommand{Control: &db.ControlJob{
					TenantID: "t", RunID: "r", Actor: "caller", Change: djob.JobControlChange{Pause: true},
				}})
				time.Sleep(11 * time.Second)
				synctest.Wait()
				paused, err := b.GetJobRun("t", "r")
				require.NoError(t, err)
				require.Equal(t, db.JobPaused, paused.Status)
				require.True(t, paused.LeaseUntil.After(start.LeaseUntil))
				require.NoError(t, <-done)
				require.True(t, time.Now().Before(start.LeaseUntil))
				require.Equal(t, []string{"submit", "quiesce", "close"}, events)
				b.restart(t)
				run, err := b.GetJobRun("t", "r")
				require.NoError(t, err)
				require.True(t, run.Lifecycle.Stopped)
				require.Equal(t, db.JobUnknown, run.Status)
				require.Empty(t, run.OwnerID)
				slot, err := b.GetJobResource("slot")
				require.NoError(t, err)
				require.Equal(t, tc.wantState, slot.State)
			})
		})
	}
}

func TestLifecycleExecutionDeadlinePreservesResultAuthority(t *testing.T) {
	for _, phase := range []string{"dispatch", "in-flight"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				policy := djob.DefaultJobLifecyclePolicy()
				policy.MaxLifetime = 8 * time.Second
				b := governedOperation(t, policy)
				deadline := time.Now().Add(policy.MaxLifetime)
				registry := handlers.Builtins()
				var calls int
				registry.Drivers[Version{Name: "test", Version: "1"}] = func(run db.JobRun) (Driver, error) {
					require.Nil(t, run.Lifecycle, "driver must not receive operator policy or accounting")
					if phase == "dispatch" {
						time.Sleep(policy.MaxLifetime)
					}
					return &testDriver{execute: func(ctx context.Context, a Action) Effect {
						calls++
						until, ok := ctx.Deadline()
						require.True(t, ok)
						require.True(t, deadline.Equal(until))
						remoteUntil, ok := ActionAuthorityDeadline(ctx)
						require.True(t, ok)
						require.True(t, deadline.Equal(remoteUntil))
						<-ctx.Done()
						_, ok = ActionAuthorityDeadline(ctx)
						require.False(t, ok)
						// Simulate a receipt obtained before a driver finished cleanup.
						return pendingOperation(ctx, a)
					}}, nil
				}
				result, err := worker(t, b, Config{OperationTimeout: time.Minute}, registry).Execute(t.Context(), "t", "r")
				require.NoError(t, err)
				require.True(t, result.Run.Lifecycle.Stopped)
				require.Equal(t, db.JobUnknown, result.Run.Status)
				require.Empty(t, result.Run.OwnerID)
				b.restart(t)
				a, err := b.GetJobAction("t", "r", 1)
				require.NoError(t, err)
				if phase == "dispatch" {
					require.Zero(t, calls)
					require.Equal(t, db.EffectFailed, a.Status)
				} else {
					require.Equal(t, 1, calls)
					require.Equal(t, db.EffectSucceeded, a.Status)
					require.JSONEq(t, `{"id":"op-1","status":"pending"}`, string(a.Result))
				}
			})
		})
	}
}

func TestLifecycleCallbackCannotBypassPollFloor(t *testing.T) {
	t.Run("success", func(t *testing.T) { exerciseLifecyclePoll(t, 5) })
	t.Run("decision cap", func(t *testing.T) { exerciseLifecyclePoll(t, 3) })
}

func exerciseLifecyclePoll(t *testing.T, limit int) {
	synctest.Test(t, func(t *testing.T) {
		p := djob.DefaultJobLifecyclePolicy()
		p.MinPollInterval = 5 * time.Second
		b := governedOperation(t, p, "slot")
		state(t, b, db.JobCommand{Signal: &db.SignalJob{
			TenantID: "t", RunID: "r", EventID: "hint", Key: handlers.OperationKey("op-1"),
		}})
		started := time.Now()
		var calls []string
		registry := handlers.Builtins()
		handler := registry.Handlers[Version{Name: "operation", Version: "1"}]
		decisions := 0
		registry.Handlers[Version{Name: "operation", Version: "1"}] = func(v View) (Decision, error) {
			require.Nil(t, v.Run.Lifecycle)
			decisions++
			return handler(v)
		}
		registry.Drivers[Version{Name: "test", Version: "1"}] = func(db.JobRun) (Driver, error) {
			return &testDriver{execute: func(ctx context.Context, a Action) Effect {
				calls = append(calls, a.Operation)
				if a.Operation == "submit" {
					return pendingOperation(ctx, a)
				}
				require.Equal(t, p.MinPollInterval, time.Since(started))
				return Effect{Status: db.EffectSucceeded, Data: []byte(`{"id":"op-1","status":"succeeded"}`)}
			}}, nil
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		r, err := worker(t, b, Config{MaxDecisions: limit, PollInterval: 100 * time.Millisecond}, registry).Execute(ctx, "t", "r")
		require.NoError(t, err)
		require.Equal(t, limit, decisions)
		if limit == 3 {
			require.Equal(t, db.JobUnknown, r.Run.Status)
			require.Contains(t, r.Run.Error, "decision budget")
			require.Equal(t, []string{"submit"}, calls)
			return
		}
		require.Equal(t, db.JobSucceeded, r.Run.Status)
		require.Equal(t, []string{"submit", "reconcile"}, calls)
		event, err := b.GetJobEvent("t", "r", "hint")
		require.NoError(t, err)
		require.True(t, event.ConsumedAt.Equal(started.Add(p.MinPollInterval)))
	})
}

func TestLifecycleActionBudgetSurvivesReleaseAndRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := djob.DefaultJobLifecyclePolicy()
		p.MaxActions = 1
		b := governedOperation(t, p)
		registry := handlers.Builtins()
		var submitted int
		registry.Drivers[Version{Name: "test", Version: "1"}] = func(db.JobRun) (Driver, error) {
			return &testDriver{execute: func(ctx context.Context, a Action) Effect {
				submitted++
				require.Equal(t, "submit", a.Operation)
				return pendingOperation(ctx, a)
			}}, nil
		}
		execute := func() *db.JobRun {
			t.Helper()
			r, err := worker(t, b, Config{}, registry).Execute(t.Context(), "t", "r")
			require.NoError(t, err)
			return r.Run
		}
		first := execute()
		require.Equal(t, db.JobWaiting, first.Status)
		require.Empty(t, first.OwnerID)
		b.restart(t)
		state(t, b, db.JobCommand{Signal: &db.SignalJob{
			TenantID: "t", RunID: "r", EventID: "hint", Key: handlers.OperationKey("op-1"),
		}})
		stopped := execute()
		require.Equal(t, db.JobUnknown, stopped.Status)
		require.EqualValues(t, 2, stopped.AttemptCount)
		require.EqualValues(t, 1, stopped.ActionCount)
		require.Equal(t, 1, submitted)
		event, err := b.GetJobEvent("t", "r", "hint")
		require.NoError(t, err)
		require.True(t, event.ConsumedAt.IsZero(), "a denied action cannot consume its input")
	})
}

func TestLifecycleCallbackBudgetRefusalAndRecovery(t *testing.T) {
	p := djob.DefaultJobLifecyclePolicy()
	p.MaxHistoryBytes = 32 << 10
	b := governedOperation(t, p)
	before, err := b.GetJobLifecycleUsage("t")
	require.NoError(t, err)
	handler, err := CallbackHandler(b, func(*http.Request) (string, error) { return "t", nil })
	require.NoError(t, err)
	body := `{"run_id":"r","event_id":"event","key":"report","data":"` + strings.Repeat("YWFh", 16<<10) + `"}`
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/callback", strings.NewReader(body)))
	require.Equal(t, http.StatusTooManyRequests, response.Code)
	require.NotEmpty(t, response.Header().Get("Retry-After"))
	_, err = b.GetJobEvent("t", "r", "event")
	require.Error(t, err)
	after, err := b.GetJobLifecycleUsage("t")
	require.NoError(t, err)
	require.Equal(t, before, after)
	run := state(t, b, db.JobCommand{Cancel: &db.CancelJob{TenantID: "t", RunID: "r", Reason: "abandoned"}}).Job.Run
	require.Equal(t, db.JobCancelled, run.Status)
}

func TestLifecycleRevocationSettlesInFlightWorkBeforeRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := governedOperation(t, djob.DefaultJobLifecyclePolicy(), "slot")
		started := make(chan struct{})
		quiescing := make(chan struct{})
		release := make(chan struct{})
		reg := handlers.Builtins()
		reg.Drivers[Version{Name: "test", Version: "1"}] = func(db.JobRun) (Driver, error) {
			return &testDriver{execute: func(ctx context.Context, a Action) Effect {
				close(started)
				<-ctx.Done()
				return pendingOperation(ctx, a)
			}, quiet: func(ctx context.Context) error {
				close(quiescing)
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}}, nil
		}
		w := worker(t, b, Config{PollInterval: time.Second}, reg)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, err := w.Execute(ctx, "t", "r")
			done <- err
		}()
		<-started
		run, err := b.GetJobRun("t", "r")
		require.NoError(t, err)
		revoke := state(t, b, db.JobCommand{Lifecycle: &db.LifecycleJob{
			TenantID: "t", RunID: "r", Actor: "ops",
			Change: djob.JobLifecycleChange{ExpectedRevision: run.Lifecycle.Revision, Revoke: true, Reason: "revoke grant"},
		}}).Job.Run
		require.True(t, revoke.Lifecycle.Stopped)
		require.Equal(t, db.EffectAuthorized, revoke.PendingAction.Status)
		<-quiescing
		require.Less(t, time.Since(revoke.CancelRequestedAt), 2*time.Second)
		action, err := b.GetJobAction("t", "r", 1)
		require.NoError(t, err)
		require.Equal(t, db.EffectSucceeded, action.Status)
		resource, err := b.GetJobResource("slot")
		require.NoError(t, err)
		require.Equal(t, db.ResourceOwned, resource.State)
		require.Equal(t, run.AttemptID, resource.AttemptID)
		close(release)
		require.NoError(t, <-done)
		run, err = b.GetJobRun("t", "r")
		require.NoError(t, err)
		require.Equal(t, db.JobUnknown, run.Status)
		require.Equal(t, "revoke grant", run.Lifecycle.Reason)
		resource, err = b.GetJobResource("slot")
		require.NoError(t, err)
		require.Equal(t, db.ResourceAvailable, resource.State)
	})
}

func TestLifecycleDispatcherSkipsElapsedGrantBeforeSweep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := djob.DefaultJobLifecyclePolicy()
		p.MaxLifetime = time.Second
		b := governedOperation(t, p)
		time.Sleep(time.Second)
		launch(t, b, "t", "report", "z")
		before := len(b.commands)
		registry := handlers.Builtins()
		registry.Drivers[Version{Name: "test", Version: "1"}] = func(db.JobRun) (Driver, error) {
			return &testDriver{execute: pendingOperation}, nil
		}
		d, err := NewDispatcher(b, DispatchConfig{MaxConcurrent: 1}, Config{}, registry)
		require.NoError(t, err)
		defer d.Close(context.Background())
		n, err := d.Tick(t.Context())
		require.NoError(t, err)
		require.Equal(t, 1, n)
		synctest.Wait()
		require.Zero(t, d.Active())
		require.Greater(t, len(b.commands), before)
		require.Equal(t, "z", b.commands[before].Job.Claim.RunID)
		for _, command := range b.commands[before:] {
			if command.Job.Claim != nil {
				require.NotEqual(t, "r", command.Job.Claim.RunID)
			}
		}
	})
}
