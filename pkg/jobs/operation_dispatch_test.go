package jobs

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/duravela/djob/pkg/db"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/duravela/djob/sdk/go/handlers"
	"github.com/stretchr/testify/require"
)

// Time spent waiting for a committed authorization or preparing a driver
// consumes the original submission budget. A known skip survives restart.
func TestOperationNoFirstSubmitAfterDeadline(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		ackDelay, factoryDelay time.Duration
	}{
		{"authorization at deadline", time.Second, 0},
		{"factory at deadline", 0, time.Second},
		{"factory past deadline", 0, 2 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newBackend(t)
				cfg := handlers.OperationInput{Timeout: time.Second, CancelOnTimeout: true}
				prepareOperation(t, b, cfg, db.JobBinding{Driver: "test", Resources: []string{"slot"}})
				policy := djob.DefaultJobLifecyclePolicy()
				state(t, b, db.JobCommand{Lifecycle: &db.LifecycleJob{TenantID: "t", Actor: "ops", Change: djob.JobLifecycleChange{Policy: &policy, Reason: "limit report jobs"}}})
				launch(t, b, "t", "report", "r")
				backend := &faultBackend{testBackend: b, after: func(c db.StateCommand, _ *db.StateResult) error {
					if c.Job.Advance != nil && c.Job.Advance.Kind == db.JobDoAction {
						time.Sleep(tc.ackDelay)
					}
					return nil
				}}
				reg := handlers.Builtins()
				var factories, closed int
				var calls []string
				reg.Drivers[Version{Name: "test", Version: "1"}] = func(db.JobRun) (Driver, error) {
					factories++
					time.Sleep(tc.factoryDelay)
					return &testDriver{execute: func(ctx context.Context, a Action) Effect {
						calls = append(calls, a.Operation)
						return pendingOperation(ctx, a)
					}, close: func(context.Context) error { closed++; return nil }}, nil
				}
				r, err := worker(t, backend, Config{}, reg).Execute(t.Context(), "t", "r")
				require.NoError(t, err)
				require.Empty(t, calls)
				require.Equal(t, factories, closed)
				if tc.ackDelay == 0 {
					require.Equal(t, 1, factories)
				} else {
					require.Zero(t, factories)
				}
				require.Equal(t, db.JobFailed, r.Run.Status)
				require.EqualValues(t, 1, r.Run.ActionCount)
				b.restart(t)
				action, err := b.GetJobAction("t", "r", 1)
				require.NoError(t, err)
				require.Equal(t, db.EffectFailed, action.Status)
				require.Contains(t, action.Error, "deadline elapsed before submission")
				resource, err := b.GetJobResource("slot")
				require.NoError(t, err)
				require.Equal(t, db.ResourceAvailable, resource.State)
			})
		})
	}
}

func TestOperationSubmitDeadlinePreservesInFlightEvidence(t *testing.T) {
	for _, status := range []db.EffectStatus{db.EffectSucceeded, db.EffectUnknown} {
		t.Run(string(status), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newBackend(t)
				cfg := handlers.OperationInput{Timeout: 2 * time.Second, CancelOnTimeout: true}
				launchOperation(t, b, cfg, db.JobBinding{Driver: "test"})
				end := time.Now().Add(cfg.Timeout)
				var calls []string
				reg := handlers.Builtins()
				reg.Drivers[Version{Name: "test", Version: "1"}] = func(db.JobRun) (Driver, error) {
					time.Sleep(time.Second)
					return &testDriver{execute: func(ctx context.Context, a Action) Effect {
						calls = append(calls, a.Operation)
						local, ok := ctx.Deadline()
						require.True(t, ok)
						remote, ok := ActionAuthorityDeadline(ctx)
						require.True(t, ok)
						if a.Operation == "submit" {
							require.True(t, local.Equal(end))
							require.True(t, remote.Equal(end))
							<-ctx.Done()
							_, ok = ActionAuthorityDeadline(ctx)
							require.False(t, ok)
							if status == db.EffectUnknown {
								return Effect{Status: status, Error: "submission acknowledgement lost"}
							}
							return pendingOperation(ctx, a)
						}
						// A confirmed acceptance may still require explicit cancellation
						// and a subsequent authoritative observation after the deadline.
						require.True(t, local.After(end))
						require.True(t, remote.After(end))
						if a.Operation == "reconcile" {
							return Effect{Status: db.EffectSucceeded, Data: []byte(`{"id":"op-1","status":"cancelled"}`)}
						}
						return pendingOperation(ctx, a)
					}}, nil
				}
				r, err := worker(t, b, Config{}, reg).Execute(t.Context(), "t", "r")
				require.NoError(t, err)
				if status == db.EffectUnknown {
					require.Equal(t, []string{"submit"}, calls)
					require.Equal(t, db.JobUnknown, r.Run.Status)
				} else {
					require.Equal(t, []string{"submit", "cancel", "reconcile"}, calls)
					require.Equal(t, db.JobCancelled, r.Run.Status)
				}
				b.restart(t)
				a, err := b.GetJobAction("t", "r", 1)
				require.NoError(t, err)
				require.Equal(t, status, a.Status)
			})
		})
	}
}
