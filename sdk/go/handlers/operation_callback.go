// Copyright (c) 2026 Sebastian Kaiser
// SPDX-License-Identifier: Apache-2.0

package handlers

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"time"

	"github.com/duravela/djob/sdk/go"
)

// OperationHintID maps a stable provider notification ID into the run inbox.
// The provider cannot choose an event ID used for control or cancellation.
func OperationHintID(operationID, eventID string) string {
	return fmt.Sprintf("operation-hint/1/%x", sha256.Sum256([]byte(OperationKey(operationID)+"/"+eventID)))
}

// AcceptedOperationDeadline validates a callback target against the pinned
// definition, the first submit receipt and a matching wait checkpoint. A
// worker checkpoint or a provider notification alone cannot grant access.
func AcceptedOperationDeadline(run djob.JobRun, submit djob.JobAction, id string) (time.Time, bool) {
	if run.Definition.Handler != "operation" || run.Definition.HandlerVersion != "1" ||
		!validOperationID(id) || run.ActionCount == 0 || run.PendingAction != nil ||
		run.WaitKey != OperationKey(id) || run.WakeAt.IsZero() ||
		submit.TenantID != run.TenantID || submit.RunID != run.ID || submit.Sequence != 1 ||
		submit.Operation != "submit" || submit.Status != djob.EffectSucceeded || submit.SessionLost {
		return time.Time{}, false
	}
	cfg, deadline, err := operationConfig(run)
	if err != nil || !bytes.Equal(cfg.Payload, submit.Input) {
		return time.Time{}, false
	}
	var report OperationReport
	if !decodeConversation(submit.Result, map[string]any{
		"id": &report.ID, "status": &report.Status, "result": &report.Result, "error": &report.Error,
	}) || report.ID != id || report.Status != "pending" || len(report.Result) != 0 || report.Error != "" {
		return time.Time{}, false
	}
	var state OperationState
	if !decodeConversation(run.State, map[string]any{
		"id": &state.ID, "phase": &state.Phase, "deadline": &state.Deadline, "cancel_requested": &state.CancelRequested,
	}) || state.Phase != "wait" || state.ID != id || !state.Deadline.Equal(deadline) {
		return time.Time{}, false
	}
	return deadline, true
}
