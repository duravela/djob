package jobs

import (
	"context"
	"encoding/json"
	"testing"
	"testing/synctest"
	"time"

	"github.com/duravela/djob/pkg/db"
	"github.com/duravela/djob/sdk/go/handlers"
	"github.com/stretchr/testify/require"
)

func TestOperationAbsoluteWakeSurvivesSlowRelease(t *testing.T) {
	const timeout = 4 * time.Second
	for _, tc := range []struct {
		name                string
		poll, cleanup, wake time.Duration
		lookup              string
	}{
		{"before poll", 2 * time.Second, time.Second, 2 * time.Second, "poll"},
		{"past poll", 2 * time.Second, 3 * time.Second, 3*time.Second + time.Nanosecond, "poll"},
		{"before deadline", 0, time.Second, timeout, "reconcile"},
		{"at deadline", 0, timeout, timeout + time.Nanosecond, "reconcile"},
		{"past deadline", 0, 5 * time.Second, 5*time.Second + time.Nanosecond, "reconcile"},
		{"past both", 2 * time.Second, 5 * time.Second, 5*time.Second + time.Nanosecond, "reconcile"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newBackend(t)
				launchOperation(t, b, handlers.OperationInput{
					Timeout: timeout, PollInterval: tc.poll, ReleaseOnWait: true,
				}, db.JobBinding{Driver: "test", Resources: []string{"slot"}})
				resource := func() *db.JobResource {
					t.Helper()
					r, err := b.GetJobResource("slot")
					require.NoError(t, err)
					return r
				}
				var calls []string
				reg := handlers.Builtins()
				reg.Drivers[Version{Name: "test", Version: "1"}] = func(run db.JobRun) (Driver, error) {
					return &testDriver{execute: func(ctx context.Context, a Action) Effect {
						_, valid := ActionAuthorityDeadline(ctx)
						require.True(t, valid)
						require.Equal(t, a.AttemptID, resource().AttemptID)
						action, err := b.GetJobAction("t", "r", a.Sequence)
						require.NoError(t, err)
						require.Equal(t, db.EffectAuthorized, action.Status)
						require.Equal(t, a.AttemptID, action.AttemptID)
						calls = append(calls, a.Operation)
						if a.Sequence == 1 {
							require.Equal(t, "submit", a.Operation)
							return Effect{Status: db.EffectSucceeded, Data: []byte(`{"id":"op-1","status":"pending"}`)}
						}
						require.Equal(t, tc.lookup, a.Operation)
						return Effect{Status: db.EffectSucceeded, Data: []byte(`{"id":"op-1","status":"succeeded"}`)}
					}, quiet: func(ctx context.Context) error {
						if run.AttemptCount == 1 {
							time.Sleep(tc.cleanup)
						}
						require.Equal(t, run.AttemptID, resource().AttemptID)
						return ctx.Err()
					}}, nil
				}
				w := worker(t, b, Config{RecoveryTimeout: 6 * time.Second}, reg)
				out, err := w.Execute(t.Context(), "t", "r")
				require.NoError(t, err)
				require.True(t, out.Yielded)
				require.Equal(t, db.JobWaiting, out.Run.Status)
				require.Equal(t, db.ResourceAvailable, resource().State)
				require.Equal(t, []string{"submit"}, calls)
				require.Equal(t, tc.wake, out.Run.WakeAt.Sub(out.Run.CreatedAt))
				var checkpoint handlers.OperationState
				require.NoError(t, json.Unmarshal(out.Run.State, &checkpoint))
				require.True(t, checkpoint.Deadline.Equal(out.Run.CreatedAt.Add(timeout)))
				b.restart(t)
				time.Sleep(time.Until(out.Run.WakeAt))
				state(t, b, db.JobCommand{Wake: &db.WakeJob{TenantID: "t", RunID: "r", WakeAt: out.Run.WakeAt}})
				out, err = w.Execute(t.Context(), "t", "r")
				require.NoError(t, err)
				require.Equal(t, db.JobSucceeded, out.Run.Status)
				require.Equal(t, []string{"submit", tc.lookup}, calls)
				require.Equal(t, uint64(2), resource().Epoch)
				require.Equal(t, db.ResourceAvailable, resource().State)
			})
		})
	}
}

func TestWorkerAdjustsOnlyPreviouslyValidAbsoluteWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newBackend(t)
		prepare(t, b, "t", "", "timer", "", nil)
		execute := func(id string, d Decision) (Result, error) {
			t.Helper()
			launch(t, b, "t", "timer", id)
			w := worker(t, b, Config{}, Registry{Handlers: map[Version]Handler{
				{Name: "timer", Version: "1"}: func(View) (Decision, error) {
					time.Sleep(time.Second)
					return d, nil
				},
			}})
			return w.Execute(t.Context(), "t", id)
		}
		now := func() time.Time { return time.Now().UTC() }
		out, err := execute("elapsed", Decision{Kind: db.JobWait, WakeAt: now().Add(time.Millisecond)})
		require.NoError(t, err)
		require.True(t, out.Run.WakeAt.Equal(now().Add(time.Nanosecond)))
		out, err = execute("relative", Decision{Kind: db.JobWait, WaitFor: time.Second})
		require.NoError(t, err)
		require.True(t, out.Run.WakeAt.Equal(now().Add(time.Second)))
		out, err = execute("event", Decision{Kind: db.JobWait, WaitKey: "event"})
		require.NoError(t, err)
		require.True(t, out.Run.WakeAt.IsZero())
		_, err = execute("past", Decision{Kind: db.JobWait, WakeAt: now().Add(-time.Millisecond)})
		require.ErrorContains(t, err, "invalid")
		_, err = execute("due", Decision{Kind: db.JobWaitRelease, WakeAt: now()})
		require.ErrorContains(t, err, "invalid")
		_, err = execute("mixed", Decision{Kind: db.JobWait, WakeAt: now().Add(time.Millisecond), WaitFor: time.Second})
		require.ErrorContains(t, err, "relative wait duration")
		at := now().Add(time.Millisecond)
		out, err = execute("complete", Decision{Kind: db.JobComplete, Status: db.JobSucceeded, WakeAt: at})
		require.NoError(t, err)
		require.Equal(t, db.JobSucceeded, out.Run.Status)
		require.Equal(t, at, b.commands[len(b.commands)-1].Job.Advance.WakeAt)
	})
}
