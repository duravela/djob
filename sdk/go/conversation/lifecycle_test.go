// Copyright (c) 2026 Sebastian Kaiser
// SPDX-License-Identifier: Apache-2.0

package conversation

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/duravela/djob/sdk/go"
)

func TestLifecycleClientRefusesMismatchedResponses(t *testing.T) {
	for _, body := range []string{
		`{}`,
		`{"tenant_id":"other","run_id":"r","status":"paused","legacy":true}`,
		`{"tenant_id":"t","run_id":"other","status":"paused","legacy":true}`,
		`{"tenant_id":"t","run_id":"r","status":"paused"}`,
		`{"tenant_id":"t","run_id":"r","status":"paused","lifecycle":{"policy":{"tenant_id":"other"}}}`,
		`{"tenant_id":"t","run_id":"r","status":"paused","legacy":true,"lifecycle":{"policy":{"tenant_id":"t"}}}`,
	} {
		h := handleFixture(t, func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, body) })
		if _, err := h.Lifecycle(t.Context()); err == nil {
			t.Fatalf("accepted malformed lifecycle snapshot %s", body)
		}
	}
	for _, body := range []string{
		`{"usage":{"tenant_id":"other"},"policy":{"tenant_id":"t"}}`,
		`{"usage":{"tenant_id":"t"},"policy":{"tenant_id":"other"}}`,
	} {
		h := handleFixture(t, func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, body) })
		if _, err := h.client.LifecycleSettings(t.Context()); err == nil {
			t.Fatalf("accepted malformed lifecycle settings %s", body)
		}
	}
	req := Request{ID: "request", At: time.Now()}
	for _, body := range []string{
		`{"request_id":"request","tenant_id":"other","run_id":"r"}`,
		`{"request_id":"request","tenant_id":"t","run_id":"other"}`,
		`{"request_id":"other","tenant_id":"t","run_id":"r"}`,
	} {
		h := handleFixture(t, func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, body) })
		if err := h.RevokeLifecycle(t.Context(), req, 2, "stop"); err == nil {
			t.Fatalf("accepted malformed lifecycle receipt %s", body)
		}
	}
}

func TestLifecycleClientLegacyAdoption(t *testing.T) {
	h := handleFixture(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/jobs/v1/lifecycle":
			io.WriteString(w, `{"tenant_id":"t","run_id":"r","status":"waiting","legacy":true}`)
		case "/api/jobs/v1/lifecycle/change":
			var q struct {
				TenantID string                  `json:"tenant_id"`
				RunID    string                  `json:"run_id"`
				Command  Request                 `json:"command"`
				Change   djob.JobLifecycleChange `json:"change"`
			}
			if err := json.NewDecoder(r.Body).Decode(&q); err != nil || q.Command.ID != "adopt-once" || q.TenantID != "t" || q.RunID != "r" || q.Change != (djob.JobLifecycleChange{Adopt: true, Reason: "migrate"}) {
				t.Errorf("unexpected adoption request %+v %v", q, err)
			}
			fmt.Fprintf(w, `{"request_id":%q,"tenant_id":"t","run_id":"r"}`, q.Command.ID)
		default:
			t.Errorf("unexpected route %s", r.URL.Path)
		}
	})
	v, err := h.Lifecycle(t.Context())
	if err != nil || !v.Legacy || v.Lifecycle != nil {
		t.Fatalf("legacy run not identified %+v %v", v, err)
	}
	if err := h.AdoptLifecycle(t.Context(), Request{ID: "adopt-once", At: time.Now()}, "migrate"); err != nil {
		t.Fatal(err)
	}
}

func TestLifecycleClientRejectsInvalidMetadataLocally(t *testing.T) {
	h := handleFixture(t, func(w http.ResponseWriter, r *http.Request) { t.Errorf("unexpected request %s", r.URL.Path) })
	req := Request{ID: "valid", At: time.Now()}
	ctx := t.Context()
	for _, err := range []error{
		h.RenewLifecycle(ctx, req, 1, 0, "extend"),
		h.RenewLifecycle(ctx, req, 1, -1, "extend"),
		h.AdoptLifecycle(ctx, Request{}, "migrate"),
		h.RevokeLifecycle(ctx, req, 1, " "),
		h.RevokeLifecycle(ctx, req, 1, strings.Repeat("x", 4097)),
		h.RevokeLifecycle(ctx, req, 1, string([]byte{0xff})),
		h.client.SetLifecyclePolicy(ctx, req, 1, djob.JobLifecyclePolicy{TenantID: "other"}, "change"),
		h.client.SetLifecyclePolicy(ctx, req, 1, djob.JobLifecyclePolicy{Revision: 2}, "change"),
		h.client.SetLifecyclePolicy(ctx, req, 1, djob.JobLifecyclePolicy{GrantDefinitionID: string([]byte{0xff})}, "change"),
	} {
		if err == nil {
			t.Fatal("accepted invalid lifecycle mutation")
		}
	}
}

func TestLifecycleAuditRequiresMatchingOperation(t *testing.T) {
	const prefix = `{"tenant_id":"t","request_id":"request","actor":"operator","reason":"change","at":"2026-01-01T10:00:00Z","revision":"1",`
	for _, suffix := range []string{
		`"operation":"policy","policy":{"tenant_id":"t","revision":"2"}}`,
		`"operation":"policy","policy":{"tenant_id":"other","revision":"1"}}`,
		`"operation":"policy","run_id":"r"}`,
		`"operation":"extend","run_id":"r"}`,
		`"operation":"move"}`,
	} {
		h := handleFixture(t, func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, prefix+suffix) })
		if _, err := h.client.LifecycleAudit(t.Context(), "request"); err == nil {
			t.Fatalf("accepted malformed lifecycle audit %s", suffix)
		}
	}
}
