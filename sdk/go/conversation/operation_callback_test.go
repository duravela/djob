// Copyright (c) 2026 Sebastian Kaiser
// SPDX-License-Identifier: Apache-2.0

package conversation

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/duravela/djob/sdk/go/handlers"
)

func TestOperationCallbackValidatesRequestAndReceipt(t *testing.T) {
	event := handlers.OperationHintID("op", "e")
	var calls atomic.Int32
	h := handleFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/jobs/v1/operation/hint" || r.Method != "POST" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		requestID, tenant, run, id := "notify", "t", "r", event
		switch calls.Add(1) {
		case 1:
			requestID = "wrong-request"
		case 2:
			tenant = "other"
		case 3:
			run = "other"
		case 4:
			id = "other"
		}
		fmt.Fprintf(w, `{"request_id":%q,"reference":{"kind":"EVENT","tenant_id":%q,"run_id":%q,"id":%q}}`, requestID, tenant, run, id)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req := Request{ID: "notify", At: time.Now()}
	c := h.client
	for _, err := range []error{
		c.HintOperation(ctx, Request{}, "r", "op", 1, "e"),
		c.HintOperation(ctx, req, "r", "op", 0, "e"),
		c.HintOperation(ctx, req, "r", "op", 1, handlers.OperationCancelID("op")),
		c.HintOperation(ctx, req, "r", "op", 1, ""),
		h.GrantOperationCallback(ctx, req, 1, "op", ""),
	} {
		if err == nil {
			t.Fatal("accepted invalid operation notification")
		}
	}
	if calls.Load() != 0 {
		t.Fatal("invalid notification reached server")
	}
	for i := 0; i < 4; i++ {
		if err := c.HintOperation(ctx, req, "r", "op", 1, "e"); err == nil {
			t.Fatalf("accepted mismatched receipt %d", i)
		}
	}
	if err := c.HintOperation(ctx, req, "r", "op", 1, "e"); err != nil {
		t.Fatal(err)
	}
}
