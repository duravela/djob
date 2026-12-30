package server

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/db"
	"github.com/duravela/djob/pkg/executor/fake"
	"github.com/duravela/djob/pkg/jobs"
	jp "github.com/duravela/djob/pkg/proto/jobs/v1"
	old "github.com/duravela/djob/pkg/proto/scheduler/v1"
	"github.com/duravela/djob/sdk/go/conversation"
	"github.com/duravela/djob/sdk/go/handlers"
	"github.com/stretchr/testify/require"
)

func TestConversationClientKeepsGatewayAcrossTurns(t *testing.T) {
	gateway := fake.New(fake.Options{})
	cfg := apiTestConfig(t.TempDir())
	cfg.APIAuth = genericCredentials()
	cfg.JobDispatch.PollInterval = 5 * time.Millisecond
	cfg.JobRegistry = func(backend JobBackend) (jobs.Registry, error) {
		r := jobs.Builtins()
		r.Drivers[jobs.Version{Name: "gateway", Version: "1"}] = jobs.GatewayFactory(backend, gateway.Factory, func(_ db.JobBinding, a jobs.Action) (string, []byte, error) {
			return "fake", append([]byte(a.Operation+":"), a.Input...), nil
		}, time.Second)
		return r, nil
	}
	s := startAPI(t, cfg, gateway)
	c := genericClient(t, s)
	_, err := apiClient(t, s).ConfigureChannel(genericContext("ops/alice"), &old.ConfigureChannelRequest{
		Command: meta("bus"), Id: "bus", GatewayId: "bus", Protocol: "fake", Endpoint: "bus",
	})
	require.NoError(t, err)
	mutateJob(t, c, "ops/alice", &jp.MutationRequest{Command: genericMeta("resource"),
		Operation: &jp.MutationRequest_PutResource{PutResource: &jp.PutResource{Spec: &jp.ResourceSpec{Id: "bus", ChannelId: "bus", Duplex: "half", Capacity: 1}}}})
	for _, tenant := range []string{"alpha", "beta"} {
		tenantAPI(t, c, tenant)
		mutateJob(t, c, "ops/alice", &jp.MutationRequest{Command: genericMeta("grant"), TenantId: tenant,
			Operation: &jp.MutationRequest_PutGrant{PutGrant: &jp.PutGrant{ResourceId: "bus", Allowed: true}}})
		mutateJob(t, c, "ops/alice", &jp.MutationRequest{Command: genericMeta("binding"), TenantId: tenant,
			Operation: &jp.MutationRequest_PutBinding{PutBinding: &jp.PutBinding{Binding: &jp.Binding{
				Id: "device", Driver: "gateway", DriverVersion: "1", Config: []byte(`{"channel_id":"bus"}`), Resources: []string{"bus"},
			}}}})
	}
	input, err := json.Marshal(handlers.ConversationInput{Operations: []string{"select", "read"}, MaxActions: 2, IdleTimeout: time.Minute})
	require.NoError(t, err)
	meter := definitionAPI(t, c, "alpha", "meter", "conversation", "device", input)
	definitionAPI(t, c, "beta", "poll", "invoke", "device", nil)

	api := httptest.NewTLSServer(s.jobs.HTTPHandler())
	defer api.Close()
	client, err := conversation.NewClient(api.URL, "alpha", genericToken("alpha/writer"), api.Client())
	require.NoError(t, err)
	ctx := t.Context()
	request := func(id string) conversation.Request { return conversation.Request{ID: id, At: time.Now()} }
	launch := request("launch")
	require.NoError(t, client.Start(ctx, launch, "session", "meter", 1))
	// A future revision may run immediately. A retry must still find the
	// original receipt, while a new conversation must not launch invoke.
	meter.Command = genericMeta("change-meter")
	meter.GetPutDefinition().ExpectedRevision = 1
	meter.GetPutDefinition().Definition.Handler = "invoke"
	mutateJob(t, c, "alpha/writer", meter)
	require.NoError(t, client.Start(ctx, launch, "session", "meter", 1))
	require.ErrorContains(t, client.Start(ctx, request("wrong-handler"), "wrong", "meter", 2), "conversation/1")
	_, err = s.application.Store.GetJobRun("alpha", "wrong")
	require.Error(t, err)
	selectMeter := handlers.ConversationCommand{Operation: "select", Input: []byte("meter-3")}
	first := request("select")
	require.NoError(t, client.Send(ctx, first, "session", 1, selectMeter))
	call := apiCall(t, gateway)
	require.Equal(t, "select:meter-3", string(call.Request.Payload))
	pending, err := client.Reply(ctx, "session", 1)
	require.NoError(t, err)
	require.Equal(t, db.EffectAuthorized, pending.Status)
	finishGatewayCall(call, "register-7")
	require.Eventually(t, func() bool {
		run, err := client.Status(ctx, "session")
		return err == nil && run.Status == db.JobWaiting && run.NextTurn == 2
	}, 3*time.Second, 5*time.Millisecond)

	// A lost acknowledgement and a redelivery under a fresh request ID both
	// refer to the same turn. Another caller cannot replace its payload.
	require.NoError(t, client.Send(ctx, first, "session", 1, selectMeter))
	require.NoError(t, client.Send(ctx, request("retry"), "session", 1, selectMeter))
	var apiErr *conversation.APIError
	err = client.Send(ctx, request("replace"), "session", 1, handlers.ConversationCommand{Operation: "select", Input: []byte("meter-4")})
	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, http.StatusConflict, apiErr.StatusCode)
	other, err := conversation.NewClient(api.URL, "alpha", genericToken("beta/writer"), api.Client())
	require.NoError(t, err)
	_, err = other.Reply(ctx, "session", 1)
	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, http.StatusForbidden, apiErr.StatusCode)
	err = other.Send(ctx, request("cross-tenant"), "session", 2, handlers.ConversationCommand{Operation: "read"})
	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, http.StatusForbidden, apiErr.StatusCode)

	// Fresh discovery suppresses busy claims. Simulate an already-issued
	// discovery result and prove the replicated claim still refuses it.
	launchAPI(t, c, "beta", "poll", "contender")
	ready, err := s.application.Store.ListDispatchJobs(nil, 16, nil)
	require.NoError(t, err)
	require.Empty(t, ready.Entries)
	at := time.Now().UTC()
	denied, err := s.application.Store.ProposeStateCommand(ctx, db.StateCommand{
		RequestID: "contending-claim", At: at, Job: &db.JobCommand{Claim: &db.ClaimJob{
			JobOwner:   db.JobOwner{TenantID: "beta", RunID: "contender", OwnerID: "racing-worker", AttemptID: "race"},
			LeaseUntil: at.Add(time.Minute),
		}},
	})
	require.Error(t, err)
	require.NotNil(t, denied.Rejection)
	require.Equal(t, "resource_busy", denied.Rejection.Code)
	require.Equal(t, fake.Stats{Started: 1, MaxActive: 1}, gateway.Stats())
	reply, err := client.Reply(ctx, "session", 1)
	require.NoError(t, err)
	require.Equal(t, db.EffectSucceeded, reply.Status)
	require.Equal(t, "select", reply.Operation)
	require.NoError(t, client.Send(ctx, request("read"), "session", 2, handlers.ConversationCommand{Operation: "read", Input: reply.Result}))
	read := apiCall(t, gateway)
	require.Equal(t, call.Request.AttemptID, read.Request.AttemptID)
	require.Equal(t, "read:register-7", string(read.Request.Payload))
	finishGatewayCall(read, "42")
	next := apiCall(t, gateway)
	require.Equal(t, "contender", next.Request.RunID)
	finishGatewayCall(next, "ok")
	run, err := client.Status(ctx, "session")
	require.NoError(t, err)
	require.Equal(t, db.JobSucceeded, run.Status)
	reply, err = client.Reply(ctx, "session", 2)
	require.NoError(t, err)
	require.Equal(t, []byte("42"), reply.Result)
	require.Eventually(t, func() bool {
		run, err := s.application.Store.GetJobRun("beta", "contender")
		return err == nil && run.Status == db.JobSucceeded
	}, 3*time.Second, 5*time.Millisecond)
	require.Equal(t, fake.Stats{Started: 3, MaxActive: 1}, gateway.Stats())
}

func TestConversationConcurrentSendersShareOneTurn(t *testing.T) {
	var calls atomic.Int32
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = io.Copy(w, r.Body)
	}))
	defer remote.Close()
	cfg := apiTestConfig(t.TempDir())
	cfg.APIAuth = genericCredentials()
	cfg.JobDispatch.PollInterval = 5 * time.Millisecond
	cfg.JobRegistry = func(JobBackend) (jobs.Registry, error) {
		r := jobs.Builtins()
		r.Drivers[jobs.Version{Name: "http", Version: "1"}] = jobs.HTTPFactory(remote.Client())
		return r, nil
	}
	s := startAPI(t, cfg)
	c := genericClient(t, s)
	tenantAPI(t, c, "alpha")
	binding, err := json.Marshal(jobs.HTTPBinding{Operations: []jobs.HTTPOperation{{Name: "echo", Method: "POST", URL: remote.URL}}})
	require.NoError(t, err)
	mutateJob(t, c, "ops/alice", &jp.MutationRequest{Command: genericMeta("binding"), TenantId: "alpha",
		Operation: &jp.MutationRequest_PutBinding{PutBinding: &jp.PutBinding{Binding: &jp.Binding{Id: "echo", Driver: "http", DriverVersion: "1", Config: binding}}}})
	definitionAPI(t, c, "alpha", "echo", "conversation", "echo", []byte(`{"operations":["echo"],"max_actions":3,"idle_timeout_ns":60000000000}`))
	api := httptest.NewTLSServer(s.jobs.HTTPHandler())
	defer api.Close()
	writer, err := conversation.NewClient(api.URL, "alpha", genericToken("alpha/writer"), api.Client())
	require.NoError(t, err)
	callback, err := conversation.NewClient(api.URL, "alpha", genericToken("alpha/callback"), api.Client())
	require.NoError(t, err)
	ctx := t.Context()
	req := func(id string) conversation.Request { return conversation.Request{ID: id, At: time.Now()} }
	require.NoError(t, writer.Start(ctx, req("start"), "race", "echo", 1))
	type outcome struct {
		input string
		err   error
	}
	results := make(chan outcome, 2)
	for _, value := range []string{"left", "right"} {
		go func() {
			err := callback.Send(ctx, req(value), "race", 1, handlers.ConversationCommand{Operation: "echo", Input: []byte(value)})
			results <- outcome{value, err}
		}()
	}
	winner, loser := <-results, <-results
	if winner.err != nil {
		winner, loser = loser, winner
	}
	require.NoError(t, winner.err)
	var apiErr *conversation.APIError
	require.ErrorAs(t, loser.err, &apiErr)
	require.Equal(t, http.StatusConflict, apiErr.StatusCode)
	_, err = callback.Reply(ctx, "race", 1)
	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, http.StatusForbidden, apiErr.StatusCode)
	require.NoError(t, writer.Send(ctx, req("finish"), "race", 2, handlers.ConversationCommand{Finish: true}))
	require.Eventually(t, func() bool {
		run, err := writer.Status(ctx, "race")
		return err == nil && run.Status == db.JobSucceeded && run.ActionCount == 1
	}, 3*time.Second, 5*time.Millisecond)
	reply, err := writer.Reply(ctx, "race", 1)
	require.NoError(t, err)
	require.Equal(t, winner.input, string(reply.Result))

	require.NoError(t, writer.Start(ctx, req("start-again"), "stop", "echo", 1))
	require.NoError(t, writer.Cancel(ctx, req("stop"), "stop", "no work left"))
	require.Eventually(t, func() bool {
		run, err := writer.Status(ctx, "stop")
		return err == nil && run.Status == db.JobCancelled && run.ActionCount == 0
	}, 3*time.Second, 5*time.Millisecond)
	require.EqualValues(t, 1, calls.Load())
}
