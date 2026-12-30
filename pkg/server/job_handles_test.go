package server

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
	"github.com/duravela/djob/pkg/jobs"
	jp "github.com/duravela/djob/pkg/proto/jobs/v1"
	"github.com/duravela/djob/sdk/go/conversation"
	"github.com/stretchr/testify/require"
)

func TestJobHandleReattachesAndAwaitsDurableHistory(t *testing.T) {
	var calls atomic.Int32
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		io.WriteString(w, "accepted")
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
	binding, err := json.Marshal(jobs.HTTPBinding{Operations: []jobs.HTTPOperation{{Name: "request", Method: "POST", URL: remote.URL}}})
	require.NoError(t, err)
	mutateJob(t, c, "ops/alice", &jp.MutationRequest{Command: genericMeta("binding"), TenantId: "alpha",
		Operation: &jp.MutationRequest_PutBinding{PutBinding: &jp.PutBinding{Binding: &jp.Binding{Id: "submit", Driver: "http", DriverVersion: "1", Config: binding}}}})
	definitionAPI(t, c, "alpha", "async", "request-reply", "submit", []byte(`{"correlation_key":"completion"}`))

	api := httptest.NewTLSServer(s.jobs.HTTPHandler())
	defer api.Close()
	client := func(actor string) *conversation.Client {
		cl, err := conversation.NewClient(api.URL, "alpha", genericToken(actor), api.Client())
		require.NoError(t, err)
		return cl
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	req := func(id string) conversation.Request { return conversation.Request{ID: id, At: time.Now()} }
	launch := req("launch")
	writer := client("alpha/writer")
	h, err := writer.Launch(ctx, launch, "report", "async", 1)
	require.NoError(t, err)
	require.Equal(t, "report", h.ID())
	_, err = writer.Launch(ctx, launch, h.ID(), "async", 1)
	require.NoError(t, err)
	reply, err := h.AwaitReply(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, db.EffectSucceeded, reply.Status)
	require.Equal(t, []byte("accepted"), reply.Result)
	require.Eventually(t, func() bool {
		s, err := h.Status(ctx)
		return err == nil && s.Status == db.JobWaiting && s.WaitKey == "completion" && s.Summary && len(s.State) == 0 && len(s.Result) == 0 && s.NextTurn == 0
	}, 3*time.Second, 5*time.Millisecond)

	// A dropped client and its cancelled wait leave the run untouched.
	wait, stop := context.WithTimeout(ctx, 25*time.Millisecond)
	defer stop()
	_, err = h.Await(wait)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	reader, err := client("alpha/reader").Attach(ctx, h.ID())
	require.NoError(t, err)
	snapshot, err := reader.Inspect(ctx)
	require.NoError(t, err)
	require.False(t, snapshot.CancelRequested)
	require.Equal(t, []byte("awaiting-reply"), snapshot.State)
	var apiErr *conversation.APIError
	for _, subject := range []string{"beta/writer", "alpha/callback"} {
		_, err = client(subject).Attach(ctx, h.ID())
		require.ErrorAs(t, err, &apiErr)
		require.Equal(t, http.StatusForbidden, apiErr.StatusCode)
	}
	err = reader.Cancel(ctx, req("forbidden"), "stop")
	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, http.StatusForbidden, apiErr.StatusCode)
	require.NoError(t, h.Signal(ctx, req("progress"), "first", "progress", []byte("50%")))
	done := req("done")
	require.NoError(t, h.Signal(ctx, done, "second", "completion", []byte("complete")))
	require.NoError(t, h.Signal(ctx, done, "second", "completion", []byte("complete")))
	final, err := reader.Await(ctx)
	require.NoError(t, err)
	require.Equal(t, db.JobSucceeded, final.Status)
	require.Equal(t, []byte("complete"), final.Result)
	require.EqualValues(t, 1, calls.Load())
	_, err = reader.AwaitReply(ctx, 2)
	require.ErrorIs(t, err, conversation.ErrNoReply)

	first, err := reader.History(ctx, conversation.Events, 1, "")
	require.NoError(t, err)
	require.Len(t, first.Records, 1)
	require.NotEmpty(t, first.NextPageToken)
	_, err = reader.History(ctx, conversation.Actions, 1, first.NextPageToken)
	require.ErrorAs(t, err, &apiErr)
	require.Equal(t, http.StatusBadRequest, apiErr.StatusCode)
	last, err := reader.History(ctx, conversation.Events, 1, first.NextPageToken)
	require.NoError(t, err)
	require.Len(t, last.Records, 1)
	require.Empty(t, last.NextPageToken)
	events := map[string]conversation.Event{}
	for _, r := range []conversation.HistoryRecord{first.Records[0], last.Records[0]} {
		events[r.Event.ID] = *r.Event
	}
	require.Equal(t, []byte("50%"), events["first"].Data)
	require.True(t, events["first"].ConsumedAt.IsZero())
	require.False(t, events["second"].ConsumedAt.IsZero())
	actions, err := reader.History(ctx, conversation.Actions, 32, "")
	require.NoError(t, err)
	require.Len(t, actions.Records, 1)
	require.Equal(t, reply, actions.Records[0].Action.Reply)
	attempts, err := reader.History(ctx, conversation.Attempts, 32, "")
	require.NoError(t, err)
	require.Len(t, attempts.Records, 2)
	for _, r := range attempts.Records {
		require.False(t, r.Attempt.FinishedAt.IsZero())
		if r.Attempt.Number == 1 {
			require.Equal(t, actions.Records[0].Action.AttemptID, r.Attempt.ID)
		}
	}
}
