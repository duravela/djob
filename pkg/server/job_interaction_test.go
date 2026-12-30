package server

import (
	"context"
	"crypto/sha256"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/db"
	"github.com/duravela/djob/pkg/jobs"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/duravela/djob/sdk/go/conversation"
	"github.com/duravela/djob/sdk/go/handlers"
	"github.com/stretchr/testify/require"
)

func TestInteractiveControlOverHTTPS(t *testing.T) {
	cfg := apiTestConfig(t.TempDir())
	cfg.APIAuth = genericCredentials()
	cfg.JobRegistry = func(JobBackend) (jobs.Registry, error) { return jobs.Builtins(), nil }
	cfg.JobDispatch.PollInterval = 5 * time.Millisecond
	s := startAPI(t, cfg)
	c := genericClient(t, s)
	tenantAPI(t, c, "alpha")
	definitionAPI(t, c, "alpha", "hash", "sha256", "", []byte("payload"))
	api := httptest.NewTLSServer(s.jobs.HTTPHandler())
	defer api.Close()
	client := func(actor string) *conversation.Client {
		cl, err := conversation.NewClient(api.URL, "alpha", genericToken(actor), api.Client())
		require.NoError(t, err)
		return cl
	}
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	req := func(id string) conversation.Request { return conversation.Request{ID: id, At: time.Now()} }
	check := func(code int, err error) {
		t.Helper()
		var apiErr *conversation.APIError
		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, code, apiErr.StatusCode, apiErr.Message)
	}
	launch := djob.ControlledLaunch{DefinitionID: "hash", DefinitionRevision: 1, Paused: true}
	for _, actor := range []string{"alpha/callback", "alpha/producer", "alpha/reader", "beta/writer"} {
		_, err := client(actor).LaunchControlled(ctx, req("denied-"+actor), "r", launch)
		check(403, err)
	}
	writer := client("alpha/writer")
	create := req("create")
	h, err := writer.LaunchControlled(ctx, create, "r", launch)
	require.NoError(t, err)
	_, err = writer.LaunchControlled(ctx, create, "r", launch)
	require.NoError(t, err)
	inspect, err := h.AwaitPaused(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, "alpha/writer", inspect.Control.Controller)
	require.Equal(t, uint64(0), inspect.Step)
	require.False(t, inspect.OwnerPresent)
	reader, err := client("alpha/reader").Attach(ctx, "r")
	require.NoError(t, err)
	check(403, reader.Resume(ctx, req("read-only"), 1))
	check(409, h.Resume(ctx, req("stale"), 0))
	require.NoError(t, h.SetPhase(ctx, req("phase"), 1, djob.JobPhase{Name: "compute"}))
	child := djob.DependencyRequest{RunID: "child", DefinitionID: "hash", DefinitionRevision: 1}
	spawn := req("spawn")
	require.NoError(t, h.DependOn(ctx, spawn, 2, child))
	require.NoError(t, h.DependOn(ctx, spawn, 2, child))
	ch, err := writer.Attach(ctx, "child")
	require.NoError(t, err)
	childResult, err := ch.Await(ctx)
	require.NoError(t, err)
	require.Equal(t, db.JobSucceeded, childResult.Status)
	inspect, err = reader.Interaction(ctx)
	require.NoError(t, err)
	require.Equal(t, db.JobPaused, inspect.Status)
	require.NotNil(t, inspect.Dependency)
	require.Equal(t, db.JobSucceeded, inspect.Dependency.Status)
	digest := sha256.Sum256([]byte("payload"))
	require.Equal(t, digest[:], inspect.Dependency.Result)
	check(400, h.Handover(ctx, req("bad-target"), 3, "agent two", nil))
	transfer := req("transfer")
	require.NoError(t, h.Handover(ctx, transfer, 3, "alpha/operator", []byte("handover notes")))
	require.NoError(t, h.Handover(ctx, transfer, 3, "alpha/operator", []byte("handover notes")))
	check(409, h.Handover(ctx, transfer, 3, "alpha/operator", []byte("changed")))
	check(403, h.Resume(ctx, req("old-controller"), 4))
	check(403, h.Signal(ctx, req("legacy-signal"), "id", "key", nil))
	check(403, h.Cancel(ctx, req("legacy-cancel"), "stale"))
	check(403, client("alpha/callback").Send(ctx, req("blocked-callback"), "r", 1, handlers.ConversationCommand{Finish: true}))
	receiver, err := client("alpha/operator").Attach(ctx, "r")
	require.NoError(t, err)
	current, err := receiver.Interaction(ctx)
	require.NoError(t, err)
	require.Equal(t, []byte("handover notes"), current.Control.Handover)
	require.Equal(t, "alpha/writer", current.Control.ChangedBy)
	require.Equal(t, "alpha/operator", current.Control.Controller)
	require.Equal(t, uint64(4), current.Control.Revision)
	check(409, receiver.Resume(ctx, req("wrong-rev"), 3))
	msg := djob.JobControlChange{ExpectedRevision: 4, Signal: &djob.JobMessage{EventID: "early", Key: "payload", Data: []byte("hello")}}
	check(403, h.Control(ctx, req("stale-sender"), msg))
	require.NoError(t, receiver.Control(ctx, req("new-sender"), msg))
	require.NoError(t, receiver.Resume(ctx, req("resume"), 4))
	result, err := receiver.Await(ctx)
	require.NoError(t, err)
	require.Equal(t, db.JobSucceeded, result.Status)
	require.Equal(t, digest[:], result.Result)
	check(400, receiver.Pause(ctx, req("terminal"), 5))
	// A lost controller cannot permanently prevent recovery. No sender
	// can convert this cancellation into a new execution authorization.
	stranded, err := writer.LaunchControlled(ctx, req("another"), "stranded", launch)
	require.NoError(t, err)
	require.NoError(t, stranded.Handover(ctx, req("retire"), 1, "retired", nil))
	recovery := djob.JobControlChange{ExpectedRevision: 2, OperatorCancel: &djob.JobCancellation{Reason: "worker identity retired"}}
	check(403, stranded.Control(ctx, req("denied-recovery"), recovery))
	operator, err := client("alpha/operator").Attach(ctx, "stranded")
	require.NoError(t, err)
	check(400, operator.Control(ctx, req("missing-reason"), djob.JobControlChange{ExpectedRevision: 2, OperatorCancel: &djob.JobCancellation{}}))
	require.NoError(t, operator.Control(ctx, req("recover"), recovery))
	audit, err := s.application.Store.GetJobRecord(db.JobRecordQuery{Kind: db.JobResolutionRecord, TenantID: "alpha", ID: jobRequestID("alpha", "recover")})
	require.NoError(t, err)
	require.Equal(t, "alpha/operator", audit.Resolution.Actor)
	require.Equal(t, "worker identity retired", audit.Resolution.Reason)
	require.Equal(t, db.JobCancelled, audit.Resolution.Status)
	// The controller identity always comes from the authenticated request.
	spoof := httptest.NewRequest(http.MethodPost, "/api/jobs/v1/control", strings.NewReader(`{"tenant_id":"alpha","actor":"alpha/operator","run_id":"r","change":{"pause":true}}`))
	spoof.Header.Set("Content-Type", "application/json")
	spoof.Header.Set("Authorization", "Bearer "+genericToken("alpha/writer"))
	rec := httptest.NewRecorder()
	s.jobs.HTTPHandler().ServeHTTP(rec, spoof)
	require.Equal(t, http.StatusBadRequest, rec.Code)
}

func TestInteractiveControlRejectsAmbiguousJSON(t *testing.T) {
	for _, body := range []string{
		`{"run_id":"r","run_id":"x"}`,
		`{"run_id":"r","RUN_ID":"x"}`,
		`{"run_id":"r","change":{"pause":true,"pause":false}}`,
		`{"run_id":"r","change":{"handover":{"controller":"a","controller":"b"}}}`,
		`{"run_id":"r","change":{"expected_revision":null}}`,
		`{"run_id":"r","change":{"resume":true}}{}`,
	} {
		r := httptest.NewRequest(http.MethodPost, "/api/jobs/v1/control", strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Authorization", "Bearer "+genericToken("alpha/writer"))
		rec := httptest.NewRecorder()
		auth, err := newAPIAuthorizer(genericCredentials())
		require.NoError(t, err)
		(&jobsServer{auth: auth}).HTTPHandler().ServeHTTP(rec, r)
		require.Equal(t, http.StatusBadRequest, rec.Code, body)
	}
}
