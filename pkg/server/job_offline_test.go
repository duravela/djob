package server

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/db"
	"github.com/duravela/djob/pkg/jobs"
	jp "github.com/duravela/djob/pkg/proto/jobs/v1"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/duravela/djob/sdk/go/conversation"
	"github.com/duravela/djob/sdk/go/handlers"
	"github.com/stretchr/testify/require"
)

// The provider lives outside the cluster. Its counters survive the death
// of a controller, as do an accepted export and the second tenant's request.
type offlineProvider struct {
	submitted, observed, unexpected, active atomic.Int32
	using, free                             chan struct{}
}

type offlineSession struct{ p *offlineProvider }

func (d offlineSession) Execute(ctx context.Context, a jobs.Action) jobs.Effect {
	p := d.p
	if p.active.Add(1) != 1 {
		p.unexpected.Add(1)
	}
	defer p.active.Add(-1)
	ok := func(data string) jobs.Effect { return jobs.Effect{Status: db.EffectSucceeded, Data: []byte(data)} }
	switch {
	case a.Operation == "submit" && a.TenantID == "alpha" && string(a.Input) == "export":
		p.submitted.Add(1)
		return ok(`{"id":"export-17","status":"pending"}`)
	case a.Operation == "execute" && a.TenantID == "beta":
		select {
		case p.using <- struct{}{}:
		default:
			p.unexpected.Add(1)
		}
		select {
		case <-p.free:
			return ok("finished")
		case <-ctx.Done():
		}
	case a.Operation == "reconcile" && a.TenantID == "alpha" && string(a.Input) == `{"id":"export-17"}`:
		p.observed.Add(1)
		return ok(`{"id":"export-17","status":"succeeded","result":"ZG9uZQ=="}`)
	}
	p.unexpected.Add(1)
	return jobs.Effect{Status: db.EffectUnknown, Error: "unexpected driver call"}
}
func (offlineSession) Quiesce(context.Context) error { return nil }
func (offlineSession) Close(context.Context) error   { return nil }

func TestOfflineOperationAcrossLeaderLoss(t *testing.T) {
	p := &offlineProvider{using: make(chan struct{}, 1), free: make(chan struct{})}
	release := sync.OnceFunc(func() { close(p.free) })
	members := startReadinessServers(t, func(cfg *Config) {
		cfg.Raft.SnapshotCount = 1000
		cfg.JobDispatch.PollInterval = 20 * time.Millisecond
		cfg.JobRegistry = func(JobBackend) (jobs.Registry, error) {
			r := jobs.Builtins()
			r.Drivers[jobs.Version{Name: "exporter", Version: "1"}] = func(db.JobRun) (jobs.Driver, error) { return offlineSession{p}, nil }
			return r, nil
		}
	})
	defer release()
	leaderExcept := func(excluded *Server) *Server {
		t.Helper()
		var next *Server
		require.Eventually(t, func() bool {
			for _, m := range members {
				if m == excluded || !m.application.Raft.IsLeader() {
					continue
				}
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				_, err := m.application.Raft.ReadBarrier(ctx)
				cancel()
				if err == nil && m.application.Raft.IsLeader() {
					next = m
					return true
				}
			}
			return false
		}, 15*time.Second, 30*time.Millisecond)
		return next
	}
	leader := leaderExcept(nil)
	c := genericClient(t, leader)
	mutateJob(t, c, "ops/alice", &jp.MutationRequest{Command: genericMeta("slot"), Operation: &jp.MutationRequest_PutResource{PutResource: &jp.PutResource{Spec: &jp.ResourceSpec{Id: "slot", Duplex: "none", Capacity: 1}}}})
	for _, tenant := range []string{"alpha", "beta"} {
		tenantAPI(t, c, tenant)
		mutateJob(t, c, "ops/alice", &jp.MutationRequest{Command: genericMeta("grant"), TenantId: tenant, Operation: &jp.MutationRequest_PutGrant{PutGrant: &jp.PutGrant{ResourceId: "slot", Allowed: true}}})
		mutateJob(t, c, "ops/alice", &jp.MutationRequest{Command: genericMeta("binding"), TenantId: tenant, Operation: &jp.MutationRequest_PutBinding{PutBinding: &jp.PutBinding{Binding: &jp.Binding{Id: "service", Driver: "exporter", DriverVersion: "1", Resources: []string{"slot"}}}}})
	}
	cfg, err := json.Marshal(handlers.OperationInput{Timeout: 6 * time.Hour, Payload: []byte("export"), ReleaseOnWait: true})
	require.NoError(t, err)
	definitionAPI(t, c, "alpha", "export", "operation", "service", cfg)
	definitionAPI(t, c, "beta", "inspect", "invoke", "service", nil)
	api := func(member *Server, subject string) *conversation.Client {
		t.Helper()
		srv := httptest.NewTLSServer(member.jobs.HTTPHandler())
		t.Cleanup(srv.Close)
		client, err := conversation.NewClient(srv.URL, "alpha", genericToken("alpha/"+subject), srv.Client())
		require.NoError(t, err)
		return client.WithResumableWaits()
	}
	req := func(id string) conversation.Request { return conversation.Request{ID: id, At: time.Now()} }
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	cursor := func() string {
		h, err := api(leader, "writer").LaunchControlled(ctx, req("start"), "report", djob.ControlledLaunch{DefinitionID: "export", DefinitionRevision: 1})
		require.NoError(t, err)
		var state conversation.Observation
		for state.Status != db.JobWaiting {
			state, err = h.WaitForChange(ctx, state.Cursor)
			require.NoError(t, err)
			require.False(t, state.Status.Terminal())
		}
		v, err := h.Interaction(ctx)
		require.NoError(t, err)
		require.False(t, v.OwnerPresent)
		require.NoError(t, h.GrantOperationCallback(ctx, req("delegate"), state.ControlRevision, "export-17", "alpha/operation_hint"))
		granted, err := h.WaitForChange(ctx, state.Cursor)
		require.NoError(t, err)
		require.EqualValues(t, 2, granted.ControlRevision)
		return granted.Cursor
	}()
	// The controller identity is now offline. Stop the Raft leader too.
	require.NoError(t, leader.Close(context.Background()))
	next := leaderExcept(leader)
	launchAPI(t, genericClient(t, next), "beta", "inspect", "inspection")
	select {
	case <-p.using:
	case <-time.After(10 * time.Second):
		t.Fatal("second tenant could not use released resource")
	}
	provider := api(next, "operation_hint")
	hint := req("notification")
	for _, request := range []conversation.Request{hint, hint, req("redelivery")} {
		require.NoError(t, provider.HintOperation(ctx, request, "report", "export-17", 2, "provider-event"))
	}
	waiting, err := next.application.Store.GetJobRun("alpha", "report")
	require.NoError(t, err)
	require.Equal(t, db.JobReady, waiting.Status)
	require.Empty(t, waiting.OwnerID)
	require.Zero(t, p.observed.Load(), "a hint cannot claim the resource or finish the run")
	release()
	// No client has resumed or issued a poll. Reconciliation must finish
	// independently before a new process attaches on the other survivor.
	var follower *Server
	for _, m := range members {
		if m != leader && m != next {
			follower = m
		}
	}
	require.NotNil(t, follower)
	require.Eventually(t, func() bool {
		r, e := follower.application.Store.GetJobRun("alpha", "report")
		return e == nil && r.Status.Terminal()
	}, 12*time.Second, 20*time.Millisecond)
	reader, err := api(follower, "reader").Attach(ctx, "report")
	require.NoError(t, err)
	final, err := reader.WaitForChange(ctx, cursor)
	require.NoError(t, err)
	require.True(t, final.Changed)
	require.Equal(t, db.JobSucceeded, final.Status)
	require.EqualValues(t, 2, final.AttemptCount)
	result, err := reader.AwaitResult(ctx)
	require.NoError(t, err)
	require.Equal(t, []byte("done"), result.Result)
	events, err := reader.History(ctx, conversation.Events, 10, "")
	require.NoError(t, err)
	require.Len(t, events.Records, 1)
	require.False(t, events.Records[0].Event.ConsumedAt.IsZero())
	require.EqualValues(t, 1, p.submitted.Load())
	require.EqualValues(t, 1, p.observed.Load())
	require.Zero(t, p.unexpected.Load())
}
