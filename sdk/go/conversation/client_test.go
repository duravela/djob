// Copyright (c) 2026 Sebastian Kaiser
// SPDX-License-Identifier: Apache-2.0

package conversation

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/duravela/djob/sdk/go/handlers"
)

func TestClientChecksRunAndTurnOnEachResponse(t *testing.T) {
	controller := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/jobs/v1/mutate":
			io.WriteString(w, `{"request_id":"send","reference":{"kind":"EVENT","tenant_id":"t","run_id":"other","id":"conversation/1/1"}}`)
		case "/api/jobs/v1/get":
			io.WriteString(w, `{"reference":{"kind":"ACTION","tenant_id":"t","run_id":"r","sequence":"1"},"action":{"run_id":"r","sequence":"2","status":"succeeded"}}`)
		}
	}))
	defer controller.Close()
	client, err := NewClient(controller.URL, "t", "test", controller.Client())
	if err != nil {
		t.Fatal(err)
	}
	err = client.Send(t.Context(), Request{ID: "send", At: time.Now()}, "r", 1, handlers.ConversationCommand{Operation: "read"})
	if err == nil {
		t.Fatal("accepted acknowledgement for a different run")
	}
	if _, err := client.Reply(t.Context(), "r", 1); err == nil {
		t.Fatal("accepted response for a different turn")
	}
}

func TestClientBoundsRequestsAndDoesNotRedirectMutations(t *testing.T) {
	var calls atomic.Int32
	controller := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Redirect(w, r, "/elsewhere", http.StatusTemporaryRedirect)
	}))
	defer controller.Close()
	if _, err := NewClient("http://controller.example", "t", "test", nil); err == nil {
		t.Fatal("accepted plaintext endpoint")
	}
	client, err := NewClient(controller.URL, "t", "test", controller.Client())
	if err != nil {
		t.Fatal(err)
	}
	req := Request{ID: "req", At: time.Now()}
	large := handlers.ConversationCommand{Operation: "select", Input: make([]byte, 96<<10)}
	if err := client.Send(t.Context(), req, "r", 1, large); err == nil || calls.Load() != 0 {
		t.Fatal("oversized JSON reached the controller")
	}
	err = client.Cancel(t.Context(), req, "r", "cancel")
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusTemporaryRedirect || calls.Load() != 1 {
		t.Fatalf("unexpected redirect handling: calls=%d, err=%v", calls.Load(), err)
	}
}

func TestClientExposesRetryHintWithoutRetrying(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		headers []string
		want    time.Duration
	}{
		{"ingress", 429, []string{"1"}, time.Second},
		{"delay", 429, []string{"30"}, 30 * time.Second},
		{"durable rejection", 429, nil, 0},
		{"conflict", 409, []string{"1"}, 0},
		{"ambiguous", 429, []string{"1", "2"}, 0},
		{"negative", 429, []string{"-1"}, 0},
		{"invalid", 429, []string{"3s"}, 0},
		{"overflow", 429, []string{"9223372037"}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			h := handleFixture(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				for _, hint := range tc.headers {
					w.Header().Add("Retry-After", hint)
				}
				w.WriteHeader(tc.status)
				// Only the transport may supply retry metadata.
				io.WriteString(w, `{"message":"refused","RetryAfter":5000000000,"retry_after":6000000000}`)
			})
			err := h.Signal(t.Context(), Request{ID: "send", At: time.Now()}, "event", "turn", []byte("read"))
			var apiErr *APIError
			if !errors.As(err, &apiErr) || apiErr.StatusCode != tc.status || apiErr.Message != "refused" || apiErr.RetryAfter != tc.want || calls.Load() != 1 {
				t.Fatalf("unexpected API error %#v, calls %d", err, calls.Load())
			}
		})
	}
}
