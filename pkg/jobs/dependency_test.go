package jobs

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/duravela/djob/pkg/db"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/stretchr/testify/require"
)

// The parent and child both require the same exclusive resource. The parent
// must give up its attempt to let the child run. Only a successful child can
// supply the input to the parent's final action.
func TestWorkerDependencyReleaseHandoverAndRestart(t *testing.T) {
	for _, outcome := range []db.JobStatus{db.JobSucceeded, db.JobFailed} {
		t.Run(string(outcome), func(t *testing.T) {
			b := newBackend(t)
			setupAction(t, b, true)
			state(t, b, db.JobCommand{PutDefinition: &db.PutJobDefinition{Definition: db.JobDefinition{
				TenantID: "t", ID: "check", GroupID: "group", BindingID: "binding",
				Runtime: db.StepRuntime, Handler: "check", HandlerVersion: "1",
			}}})
			control := func(actor string, change djob.JobControlChange) *db.JobRun {
				t.Helper()
				return state(t, b, db.JobCommand{Control: &db.ControlJob{
					TenantID: "t", RunID: "r", Actor: actor, Change: change,
				}}).Job.Run
			}
			control("operator", djob.JobControlChange{Handover: &djob.JobHandover{Controller: "first"}})

			parent := func(v View) (Decision, error) {
				if v.Run.Control != nil || v.Run.Dependency != nil {
					return Decision{}, fmt.Errorf("private control state exposed to handler")
				}
				switch string(v.Run.State) {
				case "":
					return Decision{Kind: db.JobDoAction, Operation: "prepare", State: []byte("prepared")}, nil
				case "prepared":
					return Decision{Kind: db.JobWaitRelease, WaitKey: djob.DependencyWaitKey, State: []byte("checking")}, nil
				case "checking":
					check, err := djob.DecodeJobDependency(v.Event)
					if err != nil {
						return Decision{}, err
					}
					if check.RunID != "child" || check.DefinitionID != "check" || check.Status != db.JobSucceeded {
						return Decision{Kind: db.JobComplete, Status: db.JobFailed, Error: "check failed"}, nil
					}
					return Decision{Kind: db.JobDoAction, Operation: "publish", Input: check.Result, State: []byte("published")}, nil
				case "published":
					return Decision{Kind: db.JobComplete, Status: db.JobSucceeded, Result: v.Run.PendingAction.Result}, nil
				}
				return Decision{}, fmt.Errorf("unexpected checkpoint")
			}
			var calls []string
			factory := func(run db.JobRun) (Driver, error) {
				if run.Control != nil || run.ParentID != "" || run.Dependency != nil || len(run.Dependents) != 0 {
					return nil, fmt.Errorf("private control state exposed to driver")
				}
				return &testDriver{execute: func(_ context.Context, a Action) Effect {
					calls = append(calls, a.Operation)
					switch a.Operation {
					case "prepare":
						return Effect{Status: db.EffectSucceeded}
					case "do":
						if outcome == db.JobFailed {
							return Effect{Status: db.EffectFailed}
						}
						return Effect{Status: db.EffectSucceeded, Data: []byte("verified")}
					default:
						return Effect{Status: db.EffectSucceeded, Data: a.Input}
					}
				}}, nil
			}
			registry := Registry{Handlers: map[Version]Handler{
				{Name: "job", Version: "1"}: parent, {Name: "check", Version: "1"}: oneAction,
			}, Drivers: map[Version]DriverFactory{{Name: "test", Version: "1"}: factory}}
			execute := func(backend Backend, runID string) *db.JobRun {
				t.Helper()
				r, err := worker(t, backend, Config{}, registry).Execute(t.Context(), "t", runID)
				require.NoError(t, err)
				require.Empty(t, r.Run.OwnerID)
				return r.Run
			}
			require.Equal(t, db.JobWaiting, execute(b, "r").Status)
			b.restart(t)
			control("first", djob.JobControlChange{ExpectedRevision: 1, Dependency: &djob.DependencyRequest{RunID: "child", DefinitionID: "check", DefinitionRevision: 1}})
			control("first", djob.JobControlChange{ExpectedRevision: 2, Pause: true})
			control("first", djob.JobControlChange{ExpectedRevision: 3, Handover: &djob.JobHandover{Controller: "second", Context: []byte("review")}})
			b.restart(t)
			var completions atomic.Int32
			fault := &faultBackend{testBackend: b, after: func(c db.StateCommand, _ *db.StateResult) error {
				if a := c.Job.Advance; a != nil && a.Kind == db.JobComplete && completions.Add(1) == 1 {
					return context.DeadlineExceeded
				}
				return nil
			}}
			child := execute(fault, "child")
			require.Equal(t, outcome, child.Status)
			require.Equal(t, "first", child.Control.Controller)
			require.EqualValues(t, 2, completions.Load(), "lost completion acknowledgement must replay the receipt")
			b.restart(t)
			holder, err := b.GetJobRun("t", "r")
			require.NoError(t, err)
			require.Equal(t, db.JobPaused, holder.Status)
			require.Equal(t, outcome, holder.Dependency.Status)
			require.Equal(t, "review", string(holder.Control.Handover))
			control("second", djob.JobControlChange{ExpectedRevision: 4, Resume: true})
			finished := execute(b, "r")
			require.Equal(t, outcome, finished.Status)
			require.False(t, finished.Dependency.ConsumedAt.IsZero())
			require.EqualValues(t, 2, finished.AttemptCount)
			resource, err := b.GetJobResource("resource")
			require.NoError(t, err)
			require.EqualValues(t, 3, resource.Epoch)
			require.Equal(t, db.ResourceAvailable, resource.State)
			if outcome == db.JobSucceeded {
				require.Equal(t, []string{"prepare", "do", "publish"}, calls)
				require.Equal(t, "verified", string(finished.Result))
			} else {
				require.Equal(t, []string{"prepare", "do"}, calls)
				require.Equal(t, "check failed", finished.Error)
			}
		})
	}
}
