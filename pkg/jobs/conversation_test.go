package jobs

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/db"
	"github.com/duravela/djob/sdk/go/handlers"
	"github.com/stretchr/testify/require"
)

func launchConversation(t *testing.T, b *testBackend, resources ...string) {
	t.Helper()
	state(t, b, db.JobCommand{PutTenant: &db.PutJobTenant{Tenant: db.JobTenant{ID: "t"}}})
	for _, id := range resources {
		state(t, b, db.JobCommand{PutResource: &db.PutJobResource{Spec: db.ResourceSpec{ID: id, Duplex: "half", Capacity: 1}}})
		state(t, b, db.JobCommand{Grant: &db.PutResourceGrant{Grant: db.ResourceGrant{TenantID: "t", ResourceID: id, Allowed: true}}})
	}
	state(t, b, db.JobCommand{PutBinding: &db.PutJobBinding{Binding: db.JobBinding{
		TenantID: "t", ID: "backend", Driver: "test", DriverVersion: "1", Resources: resources,
	}}})
	input, err := json.Marshal(handlers.ConversationInput{Operations: []string{"select", "read"}, MaxActions: 2, IdleTimeout: time.Minute})
	require.NoError(t, err)
	state(t, b, db.JobCommand{PutDefinition: &db.PutJobDefinition{Definition: db.JobDefinition{
		TenantID: "t", ID: "session", Runtime: db.StepRuntime, BindingID: "backend",
		Handler: "conversation", HandlerVersion: "1", Input: input,
	}}})
	launch(t, b, "t", "session", "r")
}

func conversationSignal(t *testing.T, turn uint64, operation, input string) db.JobCommand {
	t.Helper()
	data, err := json.Marshal(handlers.ConversationCommand{Operation: operation, Input: []byte(input)})
	require.NoError(t, err)
	key := handlers.ConversationKey(turn)
	return db.JobCommand{Signal: &db.SignalJob{TenantID: "t", RunID: "r", EventID: key, Key: key, Data: data}}
}

func TestConversationResumesQueuedTurnsAcrossRestart(t *testing.T) {
	b := newBackend(t)
	launchConversation(t, b)
	var calls []string
	registry := handlers.Builtins()
	registry.Drivers[Version{Name: "test", Version: "1"}] = func(db.JobRun) (Driver, error) {
		return &testDriver{execute: func(_ context.Context, a Action) Effect {
			calls = append(calls, a.Operation+":"+string(a.Input))
			return Effect{Status: db.EffectSucceeded, Data: []byte(a.Operation + "-reply")}
		}}, nil
	}
	execute := func() *db.JobRun {
		t.Helper()
		result, err := worker(t, b, Config{}, registry).Execute(t.Context(), "t", "r")
		require.NoError(t, err)
		return result.Run
	}
	// A future command cannot satisfy the first wait, even if it arrived first.
	state(t, b, conversationSignal(t, 2, "read", "register"))
	run := execute()
	require.Equal(t, db.JobWaiting, run.Status)
	require.Equal(t, handlers.ConversationKey(1), run.WaitKey)
	require.Empty(t, run.OwnerID)
	require.Empty(t, calls)
	b.restart(t)
	first := conversationSignal(t, 1, "select", "device")
	state(t, b, first)
	run = execute()
	require.Equal(t, db.JobReady, run.Status)
	require.Equal(t, handlers.ConversationKey(2), run.WaitKey)
	require.Equal(t, []string{"select:device"}, calls)
	b.restart(t)
	// Redelivery after losing the first acknowledgement must not repeat I/O.
	require.False(t, state(t, b, first).Job.Event.ConsumedAt.IsZero())
	run = execute()
	require.Equal(t, db.JobSucceeded, run.Status)
	require.Equal(t, []byte("read-reply"), run.Result)
	require.Equal(t, []string{"select:device", "read:register"}, calls)
	b.restart(t)
	for i, op := range []string{"select", "read"} {
		action, err := b.GetJobAction("t", "r", uint64(i+1))
		require.NoError(t, err)
		require.Equal(t, db.EffectSucceeded, action.Status)
		require.Equal(t, []byte(op+"-reply"), action.Result)
	}
}

func TestConversationExpiryBlocksResourceAndDoesNotReplayCommand(t *testing.T) {
	b := newBackend(t)
	launchConversation(t, b, "bus")
	first := conversationSignal(t, 1, "select", "device")
	state(t, b, first)
	calls := 0
	registry := handlers.Builtins()
	registry.Drivers[Version{Name: "test", Version: "1"}] = func(db.JobRun) (Driver, error) {
		return &testDriver{execute: func(context.Context, Action) Effect {
			calls++
			return Effect{Status: db.EffectSucceeded, Data: []byte("selected")}
		}}, nil
	}
	// The driver returned, but neither result proposal reached storage.
	fault := &faultBackend{testBackend: b, before: func(_ context.Context, c db.StateCommand) error {
		if c.Job.CompleteAction != nil {
			return context.DeadlineExceeded
		}
		return nil
	}}
	_, err := worker(t, fault, Config{}, registry).Execute(t.Context(), "t", "r")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	b.restart(t)
	run, err := b.GetJobRun("t", "r")
	require.NoError(t, err)
	require.NotNil(t, run.PendingAction)
	require.Equal(t, db.EffectAuthorized, run.PendingAction.Status)
	owner := db.JobOwner{TenantID: "t", RunID: "r", AttemptID: run.AttemptID, OwnerID: run.OwnerID}
	_, err = b.ProposeStateCommand(t.Context(), db.StateCommand{RequestID: "expire", At: run.LeaseUntil,
		Job: &db.JobCommand{Expire: &db.ExpireJob{JobOwner: owner, LeaseUntil: run.LeaseUntil}}})
	require.NoError(t, err)
	b.restart(t)
	duplicate := state(t, b, first).Job
	require.False(t, duplicate.Event.ConsumedAt.IsZero())
	require.Equal(t, db.JobUnknown, duplicate.Run.Status)
	action, err := b.GetJobAction("t", "r", 1)
	require.NoError(t, err)
	require.Equal(t, db.EffectUnknown, action.Status)
	resource, err := b.GetJobResource("bus")
	require.NoError(t, err)
	require.Equal(t, db.ResourceBlocked, resource.State)
	_, err = worker(t, b, Config{}, registry).Execute(t.Context(), "t", "r")
	require.ErrorContains(t, err, "not_ready")
	require.Equal(t, 1, calls)
}
