package jobs

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/db"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/duravela/djob/sdk/go/handlers"
	"github.com/stretchr/testify/require"
)

func launchOperation(t *testing.T, b *testBackend, cfg handlers.OperationInput, binding db.JobBinding) {
	t.Helper()
	prepareOperation(t, b, cfg, binding)
	launch(t, b, "t", "report", "r")
}

func prepareOperation(t *testing.T, b *testBackend, cfg handlers.OperationInput, binding db.JobBinding) {
	t.Helper()
	state(t, b, db.JobCommand{PutTenant: &db.PutJobTenant{Tenant: db.JobTenant{ID: "t"}}})
	for _, id := range binding.Resources {
		state(t, b, db.JobCommand{PutResource: &db.PutJobResource{Spec: db.ResourceSpec{ID: id, Duplex: "half", Capacity: 1}}})
		state(t, b, db.JobCommand{Grant: &db.PutResourceGrant{Grant: db.ResourceGrant{TenantID: "t", ResourceID: id, Allowed: true}}})
	}
	binding.TenantID, binding.ID, binding.DriverVersion = "t", "backend", "1"
	state(t, b, db.JobCommand{PutBinding: &db.PutJobBinding{Binding: binding}})
	input, err := json.Marshal(cfg)
	require.NoError(t, err)
	state(t, b, db.JobCommand{PutDefinition: &db.PutJobDefinition{Definition: db.JobDefinition{
		TenantID: "t", ID: "report", Runtime: db.StepRuntime, BindingID: binding.ID,
		Handler: "operation", HandlerVersion: "1", Input: input,
	}}})
}

func TestOperationHTTPAcceptedAndCallbackRequireConfirmedResult(t *testing.T) {
	b := newBackend(t)
	var submits, checks atomic.Int32
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		data, err := io.ReadAll(req.Body)
		if err != nil {
			t.Error(err)
			return
		}
		switch req.URL.Path {
		case "/submit":
			submits.Add(1)
			if string(data) != "run report" {
				t.Errorf("unexpected submit input %s", data)
			}
			w.WriteHeader(http.StatusAccepted)
		case "/reconcile":
			if string(data) != `{"id":"op-1"}` {
				t.Errorf("mismatched lookup %s", data)
			}
			if checks.Add(1) == 2 {
				io.WriteString(w, `{"id":"op-1","status":"succeeded","result":"cmVwb3J0"}`)
				return
			}
		default:
			t.Errorf("unexpected request %s", req.URL.Path)
		}
		io.WriteString(w, `{"id":"op-1","status":"pending"}`)
	}))
	defer remote.Close()
	config, err := json.Marshal(HTTPBinding{Operations: []HTTPOperation{
		{Name: "submit", Method: "POST", URL: remote.URL + "/submit"},
		{Name: "reconcile", Method: "POST", URL: remote.URL + "/reconcile"},
	}})
	require.NoError(t, err)
	launchOperation(t, b, handlers.OperationInput{Timeout: time.Hour, Payload: []byte("run report")}, db.JobBinding{Driver: "http", Config: config})
	registry := handlers.Builtins()
	registry.Drivers[Version{Name: "http", Version: "1"}] = HTTPFactory(remote.Client())
	execute := func(backend Backend) *db.JobRun {
		t.Helper()
		result, err := worker(t, backend, Config{}, registry).Execute(t.Context(), "t", "r")
		require.NoError(t, err)
		require.Empty(t, result.Run.OwnerID)
		return result.Run
	}
	// Lose the consensus acknowledgement for the accepted submission.
	var lost atomic.Bool
	fault := &faultBackend{testBackend: b, after: func(c db.StateCommand, _ *db.StateResult) error {
		if c.Job.CompleteAction != nil && !lost.Swap(true) {
			return context.DeadlineExceeded
		}
		return nil
	}}
	run := execute(fault)
	require.True(t, lost.Load())
	require.Equal(t, db.JobWaiting, run.Status)
	require.Empty(t, run.Result)
	var checkpoint handlers.OperationState
	require.NoError(t, json.Unmarshal(run.State, &checkpoint))
	require.Equal(t, "op-1", checkpoint.ID)
	require.True(t, checkpoint.Deadline.Equal(run.CreatedAt.Add(time.Hour)))
	b.restart(t)
	first := db.JobCommand{Signal: &db.SignalJob{TenantID: "t", RunID: "r", EventID: "first", Key: handlers.OperationKey("op-1"),
		Data: []byte(`{"id":"op-1","status":"succeeded","result":"ZmFrZQ=="}`)}}
	state(t, b, first)
	run = execute(b)
	require.Equal(t, db.JobWaiting, run.Status)
	require.Empty(t, run.Result, "an unconfirmed callback must not invent a result")
	b.restart(t)
	require.False(t, state(t, b, first).Job.Event.ConsumedAt.IsZero())
	state(t, b, db.JobCommand{Signal: &db.SignalJob{TenantID: "t", RunID: "r", EventID: "second", Key: handlers.OperationKey("op-1")}})
	run = execute(b)
	require.Equal(t, db.JobSucceeded, run.Status)
	require.Equal(t, "report", string(run.Result))
	require.EqualValues(t, 3, run.ActionCount)
	require.EqualValues(t, 1, submits.Load())
	require.EqualValues(t, 2, checks.Load())
}

func TestOperationCancellationPersistsAcrossRestartThenPolls(t *testing.T) {
	b := newBackend(t)
	launchOperation(t, b, handlers.OperationInput{Timeout: time.Hour, PollInterval: time.Millisecond, AllowCancelSignal: true}, db.JobBinding{Driver: "test"})
	var actions []string
	registry := handlers.Builtins()
	registry.Drivers[Version{Name: "test", Version: "1"}] = func(db.JobRun) (Driver, error) {
		return &testDriver{execute: func(_ context.Context, a Action) Effect {
			actions = append(actions, a.Operation)
			if a.Operation == "poll" {
				return Effect{Status: db.EffectSucceeded, Data: []byte(`{"id":"op-1","status":"cancelled"}`)}
			}
			return Effect{Status: db.EffectSucceeded, Data: []byte(`{"id":"op-1","status":"pending"}`)}
		}}, nil
	}
	execute := func() *db.JobRun {
		t.Helper()
		result, err := worker(t, b, Config{}, registry).Execute(t.Context(), "t", "r")
		require.NoError(t, err)
		return result.Run
	}
	// A cancellation can be durable before the submission receipt is handled.
	cancel := db.JobCommand{Signal: &db.SignalJob{TenantID: "t", RunID: "r", EventID: handlers.OperationCancelID("op-1"), Key: handlers.OperationKey("op-1")}}
	state(t, b, cancel)
	require.Equal(t, db.JobReady, execute().Status)
	b.restart(t)
	run := execute()
	require.Equal(t, db.JobWaiting, run.Status)
	require.Equal(t, []string{"submit", "cancel", "reconcile"}, actions)
	var checkpoint handlers.OperationState
	require.NoError(t, json.Unmarshal(run.State, &checkpoint))
	require.True(t, checkpoint.CancelRequested)
	b.restart(t)
	require.False(t, state(t, b, cancel).Job.Event.ConsumedAt.IsZero())
	time.Sleep(time.Until(run.WakeAt))
	state(t, b, db.JobCommand{Wake: &db.WakeJob{TenantID: "t", RunID: "r", WakeAt: run.WakeAt}})
	require.Equal(t, db.JobCancelled, execute().Status)
	require.Equal(t, []string{"submit", "cancel", "reconcile", "poll"}, actions)
}

func TestOperationUncertainSubmissionNeverRetries(t *testing.T) {
	b := newBackend(t)
	launchOperation(t, b, handlers.OperationInput{Timeout: time.Hour}, db.JobBinding{Driver: "test"})
	var calls int
	registry := handlers.Builtins()
	registry.Drivers[Version{Name: "test", Version: "1"}] = func(db.JobRun) (Driver, error) {
		return &testDriver{execute: func(_ context.Context, a Action) Effect {
			calls++
			return Effect{Status: db.EffectUnknown, Error: "receipt lost"}
		}}, nil
	}
	result, err := worker(t, b, Config{}, registry).Execute(t.Context(), "t", "r")
	require.NoError(t, err)
	require.Equal(t, db.JobUnknown, result.Run.Status)
	b.restart(t)
	_, err = worker(t, b, Config{}, registry).Execute(t.Context(), "t", "r")
	require.ErrorContains(t, err, "not_ready")
	require.Equal(t, 1, calls)
	action, err := b.GetJobAction("t", "r", 1)
	require.NoError(t, err)
	require.Equal(t, db.EffectUnknown, action.Status)
}

func TestOperationReleaseOnWaitReclaimsBeforeLookup(t *testing.T) {
	b := newBackend(t)
	launchOperation(t, b, handlers.OperationInput{Timeout: time.Hour, ReleaseOnWait: true}, db.JobBinding{Driver: "test", Resources: []string{"query-slot"}})
	registry := handlers.Builtins()
	var epochs []uint64
	var cleanup []string
	registry.Drivers[Version{Name: "test", Version: "1"}] = func(run db.JobRun) (Driver, error) {
		return &testDriver{execute: func(_ context.Context, a Action) Effect {
			res, err := b.GetJobResource("query-slot")
			require.NoError(t, err)
			require.Equal(t, run.AttemptID, res.AttemptID)
			epochs = append(epochs, res.Epoch)
			if a.Operation == "submit" {
				return Effect{Status: db.EffectSucceeded, Data: []byte(`{"id":"op-1","status":"pending"}`)}
			}
			require.Equal(t, "reconcile", a.Operation)
			return Effect{Status: db.EffectSucceeded, Data: []byte(`{"id":"op-1","status":"succeeded"}`)}
		}, quiet: func(context.Context) error {
			cleanup = append(cleanup, "quiesce")
			return nil
		}, close: func(context.Context) error {
			cleanup = append(cleanup, "close")
			return nil
		}}, nil
	}
	result, err := worker(t, b, Config{}, registry).Execute(t.Context(), "t", "r")
	require.NoError(t, err)
	require.True(t, result.Yielded)
	require.Equal(t, db.JobWaiting, result.Run.Status)
	require.Empty(t, result.Run.OwnerID)
	require.Equal(t, []string{"quiesce", "close"}, cleanup)
	b.restart(t)
	res, err := b.GetJobResource("query-slot")
	require.NoError(t, err)
	require.Equal(t, db.ResourceAvailable, res.State)
	state(t, b, db.JobCommand{Signal: &db.SignalJob{TenantID: "t", RunID: "r", EventID: "ready", Key: handlers.OperationKey("op-1")}})
	result, err = worker(t, b, Config{}, registry).Execute(t.Context(), "t", "r")
	require.NoError(t, err)
	require.Equal(t, db.JobSucceeded, result.Run.Status)
	require.Len(t, epochs, 2)
	require.Greater(t, epochs[1], epochs[0])
	require.Equal(t, []string{"quiesce", "close", "quiesce", "close"}, cleanup)
}

func TestOperationInitialDependencyGatesSubmission(t *testing.T) {
	for _, outcome := range []db.JobStatus{db.JobSucceeded, db.JobFailed, db.JobCancelled} {
		t.Run(string(outcome), func(t *testing.T) {
			b := newBackend(t)
			launchOperation(t, b, handlers.OperationInput{Timeout: time.Hour, Payload: []byte("pinned")}, db.JobBinding{Driver: "test"})
			state(t, b, db.JobCommand{PutDefinition: &db.PutJobDefinition{Definition: db.JobDefinition{
				TenantID: "t", ID: "check", Runtime: db.StepRuntime, Handler: "check", HandlerVersion: "1",
			}}})
			state(t, b, db.JobCommand{Control: &db.ControlJob{
				TenantID: "t", RunID: "r", Actor: "controller",
				Change: djob.JobControlChange{Dependency: &djob.DependencyRequest{RunID: "child", DefinitionID: "check", DefinitionRevision: 1}},
			}})
			registry := handlers.Builtins()
			registry.Handlers[Version{Name: "check", Version: "1"}] = func(View) (Decision, error) {
				return Decision{Kind: db.JobComplete, Status: outcome, Result: []byte("child output")}, nil
			}
			var submits int
			registry.Drivers[Version{Name: "test", Version: "1"}] = func(db.JobRun) (Driver, error) {
				return &testDriver{execute: func(_ context.Context, a Action) Effect {
					require.Equal(t, "submit", a.Operation)
					require.Equal(t, []byte("pinned"), a.Input)
					submits++
					return Effect{Status: db.EffectSucceeded, Data: []byte(`{"id":"op-1","status":"pending"}`)}
				}}, nil
			}
			_, err := worker(t, b, Config{}, registry).Execute(t.Context(), "t", "child")
			require.NoError(t, err)
			b.restart(t)
			parent, err := worker(t, b, Config{}, registry).Execute(t.Context(), "t", "r")
			require.NoError(t, err)
			require.False(t, parent.Run.Dependency.ConsumedAt.IsZero())
			if outcome == db.JobSucceeded {
				require.Equal(t, db.JobWaiting, parent.Run.Status)
				require.Equal(t, 1, submits)
			} else {
				require.Equal(t, db.JobFailed, parent.Run.Status)
				require.Zero(t, submits)
			}
		})
	}
}

func TestResourcePoolLocalCancellationRequiresSeparateQuiescence(t *testing.T) {
	for _, local := range []bool{true, false} {
		name := "provider-confirmed"
		if local {
			name = "local-intent"
		}
		t.Run(name, func(t *testing.T) {
			b := newBackend(t)
			prepareOperation(t, b, handlers.OperationInput{Timeout: time.Hour}, db.JobBinding{Driver: "test", Resources: []string{"pool"}})
			state(t, b, db.JobCommand{PutResource: &db.PutJobResource{ExpectedRevision: 1, Spec: db.ResourceSpec{ID: "pool", Duplex: "none", Capacity: 2}}})
			launch(t, b, "t", "report", "r")
			var calls atomic.Int32
			registry := handlers.Builtins()
			registry.Drivers[Version{Name: "test", Version: "1"}] = func(db.JobRun) (Driver, error) {
				return &testDriver{execute: func(_ context.Context, a Action) Effect {
					calls.Add(1)
					if a.Operation == "submit" {
						return Effect{Status: db.EffectSucceeded, Data: []byte(`{"id":"op-1","status":"pending"}`)}
					}
					if a.Operation == "reconcile" {
						return Effect{Status: db.EffectSucceeded, Data: []byte(`{"id":"op-1","status":"cancelled"}`)}
					}
					return Effect{Status: db.EffectUnknown}
				}}, nil
			}
			w := worker(t, b, Config{PollInterval: 10 * time.Millisecond}, registry)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() { _, err := w.Execute(ctx, "t", "r"); done <- err }()
			require.Eventually(t, func() bool {
				r, err := b.GetJobRun("t", "r")
				return err == nil && r.Status == db.JobWaiting && r.OwnerID != ""
			}, 5*time.Second, 5*time.Millisecond)
			if local {
				state(t, b, db.JobCommand{Cancel: &db.CancelJob{TenantID: "t", RunID: "r", Reason: "caller stopped waiting"}})
			} else {
				state(t, b, db.JobCommand{Signal: &db.SignalJob{TenantID: "t", RunID: "r", EventID: "check", Key: handlers.OperationKey("op-1")}})
			}
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			b.restart(t)
			run, err := b.GetJobRun("t", "r")
			require.NoError(t, err)
			require.Equal(t, db.JobCancelled, run.Status)
			pool, err := b.GetJobResource("pool")
			require.NoError(t, err)
			usage, err := b.GetJobLifecycleUsage("t")
			require.NoError(t, err)
			if local {
				require.EqualValues(t, 1, calls.Load(), "local cancellation must not call the provider again")
				require.Len(t, pool.Allocations, 1)
				require.Equal(t, db.ResourceBlocked, pool.Allocations[0].State)
				require.EqualValues(t, 1, usage.HeldResources)
				state(t, b, db.JobCommand{ResolveResource: &db.ResolveJobResource{ResourceID: "pool", Epoch: pool.Allocations[0].Epoch, Actor: "operator", Quiescent: true, Reason: "provider independently confirmed termination"}})
				usage, err = b.GetJobLifecycleUsage("t")
				require.NoError(t, err)
			} else {
				require.EqualValues(t, 2, calls.Load())
				require.Empty(t, pool.Allocations)
			}
			require.Zero(t, usage.HeldResources)
		})
	}
}
