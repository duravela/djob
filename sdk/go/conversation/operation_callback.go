// Copyright (c) 2026 Sebastian Kaiser
// SPDX-License-Identifier: Apache-2.0

package conversation

import (
	"context"
	"fmt"
	"strconv"

	"github.com/duravela/djob/sdk/go"
	"github.com/duravela/djob/sdk/go/handlers"
)

// GrantOperationCallback replaces the one callback grant on an accepted,
// controlled operation/1 wait. Its identity is the new control revision.
func (h *Handle) GrantOperationCallback(ctx context.Context, req Request, rev uint64, operationID, subject string) error {
	if !validID(operationID) || !validID(subject) {
		return fmt.Errorf("operation ID and callback subject are required")
	}
	return h.Control(ctx, req, djob.JobControlChange{
		ExpectedRevision: rev, GrantCallback: &djob.OperationCallbackTarget{OperationID: operationID, Subject: subject},
	})
}

// RevokeOperationCallback fences new provider hints. An event committed
// before revocation remains available for read-only reconciliation.
func (h *Handle) RevokeOperationCallback(ctx context.Context, req Request, rev uint64) error {
	return h.Control(ctx, req, djob.JobControlChange{ExpectedRevision: rev, RevokeCallback: true})
}

// HintOperation delivers an empty notification using a tenant operation_hint
// credential. It needs no read or writer access. Reuse the same request and
// stable provider event ID on retry. An acknowledgement is not an outcome.
func (c *Client) HintOperation(ctx context.Context, req Request, runID, operationID string, grantRevision uint64, eventID string) error {
	if !validID(req.ID) || len(req.ID) > 240 || req.At.IsZero() || !validID(runID) ||
		!validID(operationID) || !validID(eventID) || grantRevision == 0 || eventID == handlers.OperationCancelID(operationID) {
		return fmt.Errorf("invalid operation callback request")
	}
	req.At = req.At.UTC()
	var ack struct {
		ID        string    `json:"request_id"`
		Reference reference `json:"reference"`
	}
	err := c.post(ctx, "operation/hint", map[string]any{
		"tenant_id": c.tenant, "run_id": runID, "command": req, "operation_id": operationID,
		"grant_revision": strconv.FormatUint(grantRevision, 10), "event_id": eventID,
	}, &ack)
	if err != nil {
		return err
	}
	if ack.ID != req.ID || ack.Reference != (reference{Kind: "EVENT", Tenant: c.tenant, RunID: runID, ID: handlers.OperationHintID(operationID, eventID)}) {
		return fmt.Errorf("operation hint acknowledgement does not match request")
	}
	return nil
}
