// Copyright (c) 2026 Sebastian Kaiser
// SPDX-License-Identifier: Apache-2.0

package conversation

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/duravela/djob/sdk/go"
)

func handleFixture(t *testing.T, handler http.HandlerFunc) *Handle {
	t.Helper()
	s := httptest.NewTLSServer(handler)
	t.Cleanup(s.Close)
	c, err := NewClient(s.URL, "t", "reader", s.Client())
	if err != nil {
		t.Fatal(err)
	}
	return &Handle{client: c, runID: "r"}
}

func TestAwaitReturnsTerminalOutcomesAcrossReplicaLag(t *testing.T) {
	const snapshot = `{"reference":{"kind":"RUN","tenant_id":"t","id":"r"},"run":{"id":"r","definition":{"id":"d","revision":"1"},"summary":%t,"status":%q,"result":%q}}`
	for _, status := range []djob.JobStatus{djob.JobSucceeded, djob.JobFailed, djob.JobCancelled, djob.JobUnknown} {
		t.Run(string(status), func(t *testing.T) {
			var reads atomic.Int32
			h := handleFixture(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/jobs/v1/get" {
					t.Errorf("unexpected request %s", r.URL.Path)
				}
				switch reads.Add(1) {
				case 1, 3:
					fmt.Fprintf(w, snapshot, true, status, "")
				case 2:
					// The first full read reaches a stale follower.
					fmt.Fprintf(w, snapshot, false, "running", "")
				case 4:
					fmt.Fprintf(w, snapshot, false, status, "ZGF0YQ==")
				default:
					http.Error(w, "too many reads", 500)
				}
			})
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			got, err := h.Await(ctx)
			if err != nil || got.Status != status || string(got.Result) != "data" || got.Summary {
				t.Fatalf("Await returned %+v, %v", got, err)
			}
		})
	}
}

func TestAwaitDoesNotRegressAfterResolution(t *testing.T) {
	const snapshot = `{"reference":{"kind":"RUN","tenant_id":"t","id":"r"},"run":{"id":"r","definition":{"id":"d","revision":"1"},"summary":%t,"step":"%d","status":%q,"result":%q}}`
	var reads atomic.Int32
	h := handleFixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch reads.Add(1) {
		case 1:
			// The first summary already includes the operator's resolution.
			fmt.Fprintf(w, snapshot, true, 4, "succeeded", "")
		case 2, 4:
			fmt.Fprintf(w, snapshot, false, 3, "unknown", "")
		case 3, 5:
			// Even a full poll on stale replicas must not lower the observed step.
			fmt.Fprintf(w, snapshot, true, 3, "unknown", "")
		case 6:
			fmt.Fprintf(w, snapshot, false, 4, "succeeded", "ZGF0YQ==")
		default:
			http.Error(w, "too many reads", 500)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	got, err := h.Await(ctx)
	if err != nil || got.Step != 4 || got.Status != djob.JobSucceeded || string(got.Result) != "data" || got.Summary {
		t.Fatalf("Await returned %+v, %v", got, err)
	}
}

func TestAwaitReplyDoesNotConfuseAuthorizationWithAnOutcome(t *testing.T) {
	var reads atomic.Int32
	h := handleFixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch reads.Add(1) {
		case 1, 3:
			io.WriteString(w, `{"reference":{"kind":"RUN","tenant_id":"t","id":"r"},"run":{"id":"r","definition":{"id":"d","revision":"1"},"summary":true,"status":"running","action_count":"1"}}`)
		case 2:
			io.WriteString(w, `{"reference":{"kind":"ACTION","tenant_id":"t","run_id":"r","sequence":"1"},"action":{"run_id":"r","sequence":"1","status":"authorized"}}`)
		case 4:
			io.WriteString(w, `{"reference":{"kind":"ACTION","tenant_id":"t","run_id":"r","sequence":"1"},"action":{"run_id":"r","sequence":"1","status":"unknown"}}`)
		default:
			http.Error(w, "too many reads", 500)
		}
	})
	reply, err := h.AwaitReply(t.Context(), 1)
	if err != nil || reply.Status != djob.EffectUnknown {
		t.Fatalf("got %+v, %v", reply, err)
	}
}

func TestHandleRefusesMismatchedOrMissingRecords(t *testing.T) {
	for _, body := range []string{
		`{"records":[{"reference":{"kind":"ACTION","tenant_id":"other","run_id":"r","sequence":"1"},"action":{"run_id":"r","sequence":"1","status":"succeeded"}}]}`,
		`{"records":[{"reference":{"kind":"ACTION","tenant_id":"t","run_id":"r","sequence":"1"},"action":{"run_id":"other","sequence":"1","status":"succeeded"}}]}`,
		`{"records":[{"reference":{"kind":"ACTION","tenant_id":"t","run_id":"r","sequence":"2"},"action":{"run_id":"r","sequence":"1","status":"succeeded"}}]}`,
		`{"records":[{"reference":{"kind":"ACTION","tenant_id":"t","run_id":"r","sequence":"1"},"attempt":{"run_id":"r","id":"a"}}]}`,
		`{"records":[{"reference":{"kind":"ACTION","tenant_id":"t","run_id":"r","sequence":"1"},"action":{"run_id":"r","sequence":"1","status":"succeeded"}}],"next_page_token":"same"}`,
	} {
		h := handleFixture(t, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, body) })
		if _, err := h.History(t.Context(), Actions, 1, "same"); err == nil {
			t.Fatalf("accepted %s", body)
		}
	}
	h := handleFixture(t, func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) })
	var apiErr *APIError
	if _, err := h.client.Attach(t.Context(), h.ID()); !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusNotFound {
		t.Fatalf("attach error %v", err)
	}
	if _, err := h.Await(t.Context()); !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusNotFound {
		t.Fatalf("await error %v", err)
	}
}

func TestHandleRejectsMalformedRequestsBeforeSending(t *testing.T) {
	h := handleFixture(t, func(w http.ResponseWriter, r *http.Request) { t.Errorf("unexpected request %s", r.URL.Path) })
	valid := Request{ID: "send", At: time.Now()}
	ctx := t.Context()
	if _, err := h.client.Launch(ctx, valid, "r", "d", 0); err == nil {
		t.Fatal("accepted unpinned launch")
	}
	if _, err := h.client.Attach(ctx, " "); err == nil {
		t.Fatal("accepted empty ID")
	}
	if err := h.Signal(ctx, valid, "event", "", nil); err == nil {
		t.Fatal("accepted empty key")
	}
	if _, err := h.AwaitReply(ctx, 0); err == nil {
		t.Fatal("accepted zero sequence")
	}
	if _, err := h.History(ctx, HistoryKind("RUN"), 1, ""); err == nil {
		t.Fatal("accepted run history kind")
	}
	if _, err := h.History(ctx, Actions, 33, ""); err == nil {
		t.Fatal("accepted oversized page")
	}
}

func TestAwaitResultPreservesStatusAndStepAcrossReplicaLag(t *testing.T) {
	const record = `{"reference":{"kind":"RUN","tenant_id":"t","id":"r"},"run":{"id":"r","definition":{"id":"d","revision":"1"},"summary":%t,"step":"%d","status":%q,"result":%q,"error":%q}}`
	for _, status := range []djob.JobStatus{djob.JobSucceeded, djob.JobFailed, djob.JobCancelled, djob.JobUnknown} {
		t.Run(string(status), func(t *testing.T) {
			var calls atomic.Int32
			h := handleFixture(t, func(w http.ResponseWriter, r *http.Request) {
				n := calls.Add(1)
				summary := n%2 == 1
				if (summary && r.URL.Path != "/api/jobs/v1/get") || (!summary && r.URL.Path != "/api/jobs/v1/result") {
					t.Errorf("unexpected request %s", r.URL.Path)
				}
				switch n {
				case 1, 5:
					fmt.Fprintf(w, record, true, 4, status, "", "")
				case 2, 3, 4:
					fmt.Fprintf(w, record, summary, 3, "unknown", "", "old")
				case 6:
					fmt.Fprintf(w, record, false, 4, status, "ZGF0YQ==", "details")
				default:
					http.Error(w, "too many reads", 500)
				}
			})
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			out, err := h.AwaitResult(ctx)
			if err != nil || out.Status != status || out.ID != "r" || out.Step != 4 || out.Definition.ID != "d" || out.Definition.Revision != 1 || string(out.Result) != "data" || out.Error != "details" || calls.Load() != 6 {
				t.Fatalf("AwaitResult returned %+v, %v in %d calls", out, err, calls.Load())
			}
		})
	}
}

func TestAwaitResultChecksIdentityAndStopsOnErrors(t *testing.T) {
	const record = `{"reference":{"kind":"RUN","tenant_id":%q,"id":"r"},"run":{"id":%q,"definition":{"id":"d","revision":"%d"},"summary":%t,"step":"1","status":"succeeded"}}`
	for _, tc := range []struct {
		name, tenant, id string
		revision         int
		summary          bool
	}{
		{"tenant", "other", "r", 1, false},
		{"run", "t", "other", 1, false},
		{"definition", "t", "r", 2, false},
		{"summary", "t", "r", 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := handleFixture(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/jobs/v1/get" {
					fmt.Fprintf(w, record, "t", "r", 1, true)
					return
				}
				fmt.Fprintf(w, record, tc.tenant, tc.id, tc.revision, tc.summary)
			})
			if _, err := h.AwaitResult(t.Context()); err == nil {
				t.Fatal("accepted inconsistent outcome")
			}
		})
	}
	h := handleFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/jobs/v1/get" {
			fmt.Fprintf(w, record, "t", "r", 1, true)
			return
		}
		http.NotFound(w, r)
	})
	var apiErr *APIError
	if _, err := h.AwaitResult(t.Context()); !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusNotFound {
		t.Fatalf("unexpected error %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := h.AwaitResult(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected cancellation %v", err)
	}
}
