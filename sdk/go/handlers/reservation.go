// Copyright (c) 2026 Sebastian Kaiser
// SPDX-License-Identifier: Apache-2.0

package handlers

import (
	"encoding/json"

	"github.com/duravela/djob/sdk/go"
)

// HasReservationOption selects a command version even if configuration
// validation will fail. Historical operation/1 configurations did not
// recognize this key and must keep their original interpretation on replay.
func HasReservationOption(def djob.JobDefinition) bool {
	if def.Handler != "operation" || def.HandlerVersion != "1" {
		return false
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(def.Input, &fields) != nil {
		return false
	}
	_, ok := fields["reserve_on_wait"]
	return ok
}

// OperationReserves accepts only the pinned operation/1 contract.
func OperationReserves(run djob.JobRun) bool {
	if run.Definition.Handler != "operation" || run.Definition.HandlerVersion != "1" {
		return false
	}
	cfg, _, err := operationConfig(run)
	return err == nil && cfg.ReserveOnWait
}

// OperationReportFor validates a recorded driver response. Only poll and
// reconciliation can confirm completion. Callback payloads are never reports.
func OperationReportFor(a djob.JobAction, id string) (OperationReport, bool) {
	var r OperationReport
	if a.Status != djob.EffectSucceeded || a.SessionLost || !validOperationID(id) {
		return r, false
	}
	if !decodeConversation(a.Result, map[string]any{
		"id": &r.ID, "status": &r.Status, "result": &r.Result, "error": &r.Error,
	}) || r.ID != id {
		return OperationReport{}, false
	}
	switch a.Operation {
	case "submit", "cancel":
		if r.Status != "pending" {
			return OperationReport{}, false
		}
	case "poll", "reconcile":
	default:
		return OperationReport{}, false
	}
	switch r.Status {
	case "pending":
		if len(r.Result) != 0 || r.Error != "" {
			return OperationReport{}, false
		}
	case "succeeded", "failed", "cancelled":
	default:
		return OperationReport{}, false
	}
	return r, true
}
