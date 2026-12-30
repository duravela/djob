package server

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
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

func TestOperationCallbackOverHTTPS(t *testing.T) {
	var submitted, reconciled, unexpected atomic.Int32
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/submit":
			submitted.Add(1)
			w.WriteHeader(http.StatusAccepted)
			io.WriteString(w, `{"id":"export-1","status":"pending"}`)
			return
		case "/reconcile":
			var ref handlers.OperationRef
			if json.NewDecoder(r.Body).Decode(&ref) == nil && ref.ID == "export-1" {
				reconciled.Add(1)
				io.WriteString(w, `{"id":"export-1","status":"succeeded","result":"cmVwb3J0"}`)
				return
			}
		}
		unexpected.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer remote.Close()
	cfg := apiTestConfig(t.TempDir())
	cfg.APIAuth = genericCredentials()
	cfg.JobIngress = DefaultJobIngressConfig()
	cfg.JobIngress.Subject.Concurrent = 1
	cfg.APIAuth.Credentials = append(cfg.APIAuth.Credentials, APICredential{TenantID: "alpha", Role: APICallback, Subject: "alpha/other", Token: strings.Repeat("other-", 8)})
	cfg.JobDispatch.PollInterval = 5 * time.Millisecond
	cfg.JobRegistry = func(JobBackend) (jobs.Registry, error) {
		r := jobs.Builtins()
		r.Drivers[jobs.Version{Name: "http", Version: "1"}] = jobs.HTTPFactory(remote.Client())
		return r, nil
	}
	s := startAPI(t, cfg)
	c := genericClient(t, s)
	tenantAPI(t, c, "alpha")
	var binding jobs.HTTPBinding
	for _, op := range []string{"submit", "reconcile", "cancel"} {
		binding.Operations = append(binding.Operations, jobs.HTTPOperation{Name: op, Method: "POST", URL: remote.URL + "/" + op})
	}
	config, err := json.Marshal(binding)
	require.NoError(t, err)
	mutateJob(t, c, "ops/alice", &jp.MutationRequest{Command: genericMeta("binding"), TenantId: "alpha", Operation: &jp.MutationRequest_PutBinding{PutBinding: &jp.PutBinding{Binding: &jp.Binding{Id: "http", Driver: "http", DriverVersion: "1", Config: config}}}})
	input, err := json.Marshal(handlers.OperationInput{Timeout: time.Hour, AllowCancelSignal: true, ReleaseOnWait: true})
	require.NoError(t, err)
	definitionAPI(t, c, "alpha", "export", "operation", "http", input)
	api := httptest.NewTLSServer(s.jobs.HTTPHandler())
	defer api.Close()
	client := func(actor string) *conversation.Client {
		t.Helper()
		for _, cred := range cfg.APIAuth.Credentials {
			if cred.Subject == actor {
				cl, err := conversation.NewClient(api.URL, "alpha", cred.Token, api.Client())
				require.NoError(t, err)
				return cl
			}
		}
		t.Fatalf("unknown credential %s", actor)
		return nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	req := func(id string) conversation.Request { return conversation.Request{ID: id, At: time.Now()} }
	check := func(code int, err error) {
		t.Helper()
		var apiErr *conversation.APIError
		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, code, apiErr.StatusCode, apiErr.Message)
	}
	h, err := client("alpha/writer").LaunchControlled(ctx, req("start"), "r", djob.ControlledLaunch{DefinitionID: "export", DefinitionRevision: 1})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		run, err := s.application.Store.GetJobRun("alpha", "r")
		return err == nil && run.Status == db.JobWaiting && run.OwnerID == ""
	}, 5*time.Second, 10*time.Millisecond)
	cb := client("alpha/callback")
	check(403, cb.HintOperation(ctx, req("not-delegated"), "r", "export-1", 2, "done"))
	grant := req("grant")
	require.NoError(t, h.GrantOperationCallback(ctx, grant, 1, "export-1", "alpha/callback"))
	require.NoError(t, h.GrantOperationCallback(ctx, grant, 1, "export-1", "alpha/callback"))
	v, err := h.Interaction(ctx)
	require.NoError(t, err)
	require.NotNil(t, v.Control.Callback)
	require.EqualValues(t, 2, v.Control.Callback.Revision)
	require.Equal(t, "export-1", v.Control.Callback.OperationID)
	require.Equal(t, "alpha/callback", v.Control.Callback.Subject)
	require.NoError(t, h.Pause(ctx, req("pause"), 2))
	for _, actor := range []string{"alpha/reader", "alpha/producer", "alpha/writer", "alpha/operator", "ops/alice", "beta/callback", "alpha/other"} {
		check(403, client(actor).HintOperation(ctx, req("denied-"+actor), "r", "export-1", 2, "done"))
	}
	check(403, cb.HintOperation(ctx, req("other-op"), "r", "other", 2, "done"))
	check(403, cb.HintOperation(ctx, req("other-revision"), "r", "export-1", 3, "done"))
	_, err = cb.Attach(ctx, "r")
	check(403, err)
	// A delegated callback still cannot use the generic signal API.
	check(403, cb.Send(ctx, req("arbitrary-signal"), "r", 1, handlers.ConversationCommand{Finish: true}))
	for _, field := range []string{`"data":"YQ=="`, `"actor":"alpha/writer"`, `"key":"key"`, `"result":"ok"`, `"cancel":true`, `"event_id":"duplicate"`} {
		body := `{"tenant_id":"alpha","run_id":"r","command":{"request_id":"bad","at":"` + time.Now().UTC().Format(time.RFC3339Nano) + `"},"operation_id":"export-1","grant_revision":"2","event_id":"e",` + field + `}`
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, api.URL+"/api/jobs/v1/operation/hint", strings.NewReader(body))
		require.NoError(t, err)
		request.Header.Set("Authorization", "Bearer "+genericToken("alpha/callback"))
		request.Header.Set("Content-Type", "application/json")
		response, err := api.Client().Do(request)
		require.NoError(t, err)
		response.Body.Close()
		require.Equal(t, http.StatusBadRequest, response.StatusCode, field)
	}
	notify := req("notify")
	// Saturation refuses a provider before proposal and leaves the same
	// request available to retry. The ordinary reader lane stays available.
	provider := &apiCredential{tenantID: "alpha", subject: "alpha/callback", role: APICallback}
	release, err := s.jobs.admitJob(ctx, provider, "alpha", 1, false)
	require.NoError(t, err)
	var limited *conversation.APIError
	require.ErrorAs(t, cb.HintOperation(ctx, notify, "r", "export-1", 2, "done"), &limited)
	require.Equal(t, http.StatusTooManyRequests, limited.StatusCode)
	require.Equal(t, time.Second, limited.RetryAfter)
	_, err = h.Interaction(ctx)
	require.NoError(t, err)
	release()
	require.NoError(t, cb.HintOperation(ctx, notify, "r", "export-1", 2, "done"))
	check(409, cb.HintOperation(ctx, notify, "r", "export-1", 2, "changed"))
	require.NoError(t, h.RevokeOperationCallback(ctx, req("revoke"), 3))
	check(403, cb.HintOperation(ctx, req("revoked"), "r", "export-1", 2, "after"))
	require.NoError(t, cb.HintOperation(ctx, notify, "r", "export-1", 2, "done"))
	v, err = h.Interaction(ctx)
	require.NoError(t, err)
	require.Nil(t, v.Control.Callback)
	require.Equal(t, db.JobPaused, v.Status)
	require.Zero(t, reconciled.Load())
	require.NoError(t, h.Resume(ctx, req("resume"), 4))
	outcome, err := h.AwaitResult(ctx)
	require.NoError(t, err)
	require.Equal(t, db.JobSucceeded, outcome.Status, outcome.Error)
	require.Equal(t, []byte("report"), outcome.Result)
	require.EqualValues(t, 1, submitted.Load())
	require.EqualValues(t, 1, reconciled.Load())
	require.Zero(t, unexpected.Load())
}
