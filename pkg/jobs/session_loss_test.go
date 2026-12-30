package jobs

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/duravela/djob/pkg/db"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/duravela/djob/sdk/go/handlers"
	"github.com/stretchr/testify/require"
)

func TestOperationSessionLossSurvivesCommittedResultAndWorkerFailure(t *testing.T) {
	for _, tc := range []struct {
		name      string
		lost      bool
		interrupt bool
		oversize  bool
		resource  bool
		cancel    bool
	}{
		{name: "uninterrupted", lost: true},
		{name: "lost reply", lost: true, interrupt: true},
		{name: "concurrent cancellation", lost: true, interrupt: true, cancel: true},
		{name: "abandoned reservation", lost: true, interrupt: true, resource: true},
		{name: "oversized result", oversize: true, interrupt: true},
		{name: "recoverable submission", interrupt: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var resources []string
				if tc.resource {
					resources = []string{"slot"}
				}
				b := governedOperation(t, djob.DefaultJobLifecyclePolicy(), resources...)
				registry := handlers.Builtins()
				var calls []string
				registry.Drivers[Version{Name: "test", Version: "1"}] = func(db.JobRun) (Driver, error) {
					return &testDriver{execute: func(ctx context.Context, a Action) Effect {
						calls = append(calls, a.Operation)
						if a.Operation == "reconcile" {
							return Effect{Status: db.EffectSucceeded, Data: []byte(`{"id":"op-1","status":"succeeded"}`)}
						}
						report := pendingOperation(ctx, a)
						report.SessionLost = tc.lost
						if tc.oversize {
							report.Data = make([]byte, (1<<20)+1)
						}
						return report
					}}, nil
				}
				// Lose both acknowledgements *after* applying the same action report.
				// The attempt ends without a terminal decision or a proof of release.
				lostReply := errors.New("lost report acknowledgement")
				var ids []string
				fault := &faultBackend{testBackend: b, after: func(c db.StateCommand, _ *db.StateResult) error {
					if tc.interrupt && c.Job.CompleteAction != nil {
						ids = append(ids, c.RequestID)
						return lostReply
					}
					return nil
				}}
				out, err := worker(t, fault, Config{}, registry).Execute(t.Context(), "t", "r")
				if tc.interrupt {
					require.ErrorIs(t, err, lostReply)
					require.Len(t, ids, 2)
					require.Equal(t, ids[0], ids[1])
				} else {
					require.NoError(t, err)
					require.Equal(t, db.JobUnknown, out.Run.Status)
				}
				b.restart(t)
				action, err := b.GetJobAction("t", "r", 1)
				require.NoError(t, err)
				require.Equal(t, db.EffectSucceeded, action.Status)
				require.Equal(t, tc.lost || tc.oversize, action.SessionLost)
				if tc.oversize {
					require.Empty(t, action.Result)
					require.Contains(t, action.Error, "exceeds 1 MiB")
				} else {
					require.JSONEq(t, `{"id":"op-1","status":"pending"}`, string(action.Result))
				}
				if tc.interrupt {
					run, err := b.GetJobRun("t", "r")
					require.NoError(t, err)
					require.Equal(t, action, run.PendingAction)
					state(t, b, db.JobCommand{Signal: &db.SignalJob{TenantID: "t", RunID: "r", EventID: "hint", Key: handlers.OperationKey("op-1")}})
					if tc.cancel {
						state(t, b, db.JobCommand{Cancel: &db.CancelJob{TenantID: "t", RunID: "r", Reason: "stop"}})
					}
					time.Sleep(time.Until(run.LeaseUntil))
					state(t, b, db.JobCommand{Expire: &db.ExpireJob{
						JobOwner:   db.JobOwner{TenantID: "t", RunID: "r", AttemptID: run.AttemptID, OwnerID: run.OwnerID},
						LeaseUntil: run.LeaseUntil,
					}})
					b.restart(t)
				}
				if tc.resource {
					resource, err := b.GetJobResource("slot")
					require.NoError(t, err)
					require.Equal(t, db.ResourceBlocked, resource.State)
				}
				recovered, err := worker(t, b, Config{}, registry).Execute(t.Context(), "t", "r")
				if !tc.lost && !tc.oversize {
					// The first new attempt checkpoints the stored submission.
					// The queued callback makes its resource-free wait ready for
					// a fresh claim, which performs the authorized lookup.
					require.NoError(t, err)
					require.True(t, recovered.Yielded)
					require.Equal(t, db.JobReady, recovered.Run.Status)
					recovered, err = worker(t, b, Config{}, registry).Execute(t.Context(), "t", "r")
					require.NoError(t, err)
					require.Equal(t, db.JobSucceeded, recovered.Run.Status)
					require.Equal(t, []string{"submit", "reconcile"}, calls)
					return
				}
				require.ErrorContains(t, err, "not_ready")
				run, err := b.GetJobRun("t", "r")
				require.NoError(t, err)
				require.Equal(t, db.JobUnknown, run.Status)
				require.Empty(t, run.OwnerID)
				require.Equal(t, tc.cancel, run.CancelRequested)
				require.Equal(t, []string{"submit"}, calls)
			})
		})
	}
}
