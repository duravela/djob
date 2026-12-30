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

func TestInteractiveWorkerResumeAheadOfLocalDeadline(t *testing.T) {
	for _, tc := range []struct {
		name        string
		held, event bool
	}{
		{"held/event", true, true},
		{"held/timer", true, false},
		{"released/event", false, true},
		{"released/timer", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newBackend(t)
				if tc.held {
					launchConversation(t, b, "bus")
				} else {
					launchConversation(t, b)
				}
				reg := handlers.Builtins()
				reg.Drivers[Version{Name: "test", Version: "1"}] = func(db.JobRun) (Driver, error) {
					return &testDriver{}, nil
				}
				w := worker(t, b, Config{PollInterval: time.Second}, reg)
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
				defer cancel()
				done := make(chan error, 1)
				execute := func() {
					_, err := w.Execute(ctx, "t", "r")
					done <- err
				}
				read := func() *db.JobRun {
					t.Helper()
					synctest.Wait()
					run, err := b.GetJobRun("t", "r")
					require.NoError(t, err)
					return run
				}
				go execute()
				waiting := read()
				require.Equal(t, db.JobWaiting, waiting.Status)
				if !tc.held {
					require.NoError(t, <-done)
				}
				state(t, b, db.JobCommand{Control: &db.ControlJob{
					TenantID: "t", RunID: "r", Actor: "a", Change: djob.JobControlChange{Pause: true},
				}})
				// The controller sees the idle deadline three seconds before the worker.
				time.Sleep(time.Until(waiting.WakeAt) - 3*time.Second)
				require.Equal(t, db.JobPaused, read().Status)
				resumed, err := b.ProposeStateCommand(ctx, db.StateCommand{
					RequestID: "resume", At: waiting.WakeAt,
					Job: &db.JobCommand{Control: &db.ControlJob{
						TenantID: "t", RunID: "r", Actor: "a", Change: djob.JobControlChange{ExpectedRevision: 1, Resume: true},
					}},
				})
				require.NoError(t, err)
				if tc.held {
					require.Equal(t, db.JobRunning, resumed.Job.Run.Status)
				} else {
					require.Equal(t, db.JobReady, resumed.Job.Run.Status)
					go execute()
				}
				time.Sleep(time.Second)
				run := read()
				require.Equal(t, db.JobRunning, run.Status)
				require.Equal(t, waiting.Step, run.Step)
				if tc.event {
					key := handlers.ConversationKey(1)
					state(t, b, db.JobCommand{Signal: &db.SignalJob{
						TenantID: "t", RunID: "r", EventID: key, Key: key, Data: []byte(`{"finish":true}`),
					}})
				}
				require.NoError(t, <-done)
				run = read()
				if tc.event {
					require.Equal(t, db.JobSucceeded, run.Status)
					require.True(t, time.Now().Before(waiting.WakeAt))
				} else {
					require.Equal(t, db.JobFailed, run.Status)
					require.Equal(t, "conversation idle timeout", run.Error)
					require.True(t, time.Now().Equal(waiting.WakeAt))
				}
			})
		})
	}
}
