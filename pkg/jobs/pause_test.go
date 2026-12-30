package jobs

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/db"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/stretchr/testify/require"
)

func TestInteractiveWorkerPausesInFlightAction(t *testing.T) {
	for _, mode := range []string{"release-worker", "retain-session", "uncertain", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			b := newBackend(t)
			setupAction(t, b, mode != "release-worker")
			change := func(change djob.JobControlChange) *db.JobRun {
				t.Helper()
				return state(t, b, db.JobCommand{Control: &db.ControlJob{TenantID: "t", RunID: "r", Actor: "a", Change: change}}).Job.Run
			}
			started, allow := make(chan struct{}), make(chan struct{})
			var calls, closed atomic.Int32
			driver := &testDriver{
				execute: func(ctx context.Context, a Action) Effect {
					calls.Add(1)
					close(started)
					select {
					case <-allow:
					case <-ctx.Done():
						return Effect{Status: db.EffectUnknown}
					}
					if mode == "uncertain" {
						return Effect{Status: db.EffectUnknown, Error: "remote outcome unknown"}
					}
					return Effect{Status: db.EffectSucceeded, Data: []byte("reply")}
				},
				close: func(context.Context) error { closed.Add(1); return nil },
			}
			w := worker(t, b, Config{PollInterval: time.Millisecond}, Registry{Handlers: map[Version]Handler{{Name: "job", Version: "1"}: oneAction}, Drivers: map[Version]DriverFactory{{Name: "test", Version: "1"}: func(db.JobRun) (Driver, error) { return driver, nil }}})
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			type outcome struct {
				r   Result
				err error
			}
			done := make(chan outcome, 1)
			go func() { r, err := w.Execute(ctx, "t", "r"); done <- outcome{r, err} }()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			paused := change(djob.JobControlChange{Pause: true})
			require.Equal(t, db.JobRunning, paused.Status)
			require.Equal(t, db.EffectAuthorized, paused.PendingAction.Status)
			close(allow)
			if mode == "retain-session" || mode == "cancel" {
				require.Eventually(t, func() bool {
					run, err := b.GetJobRun("t", "r")
					return err == nil && run.Status == db.JobPaused && run.AttemptID == paused.AttemptID && run.PendingAction.Status == db.EffectSucceeded
				}, 2*time.Second, 2*time.Millisecond)
				require.Zero(t, closed.Load())
				res, err := b.GetJobResource("resource")
				require.NoError(t, err)
				require.Equal(t, db.ResourceOwned, res.State)
				if mode == "cancel" {
					change(djob.JobControlChange{ExpectedRevision: 1, Cancel: &djob.JobCancellation{Reason: "stop"}})
				} else {
					change(djob.JobControlChange{ExpectedRevision: 1, Resume: true})
				}
			}
			var got outcome
			select {
			case got = <-done:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			require.NoError(t, got.err)
			require.Equal(t, int32(1), closed.Load())
			switch mode {
			case "uncertain":
				require.Equal(t, db.JobUnknown, got.r.Run.Status)
			case "cancel":
				require.Equal(t, db.JobCancelled, got.r.Run.Status)
			default:
				if mode == "release-worker" {
					require.True(t, got.r.Yielded)
					require.Equal(t, db.JobPaused, got.r.Run.Status)
					require.Empty(t, got.r.Run.OwnerID)
					b.restart(t)
					change(djob.JobControlChange{ExpectedRevision: 1, Resume: true})
					got.r, got.err = w.Execute(ctx, "t", "r")
					require.NoError(t, got.err)
					require.Equal(t, uint64(2), got.r.Run.AttemptCount)
				}
				require.Equal(t, db.JobSucceeded, got.r.Run.Status)
				require.Equal(t, []byte("reply"), got.r.Run.Result)
			}
			require.Equal(t, int32(1), calls.Load())
		})
	}
}
