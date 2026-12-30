// Copyright (c) 2026 Sebastian Kaiser
// SPDX-License-Identifier: Apache-2.0

package handlers

import (
	"testing"
	"time"

	"github.com/duravela/djob/sdk/go"
)

func TestOperationCallbackEvidence(t *testing.T) {
	const id = "export-17"
	v := operationView(t, OperationInput{Payload: []byte("export"), Timeout: time.Minute, AllowCancelSignal: true})
	v.Run.Definition.Handler, v.Run.Definition.HandlerVersion = "operation", "1"
	v.Run.TenantID, v.Run.ID = "t", "r"
	submit := operationStep(t, &v, "submit", djob.EffectSucceeded, pendingReport)
	a := *v.Run.PendingAction
	a.Input, a.TenantID, a.RunID = submit.Input, "t", "r"
	operationStep(t, &v, string(djob.JobWait), "", "")
	deadline, ok := AcceptedOperationDeadline(v.Run, a, id)
	if !ok || !deadline.Equal(v.Now.Add(time.Minute)) {
		t.Fatalf("invalid deadline %v, accepted %v", deadline, ok)
	}
	for name, change := range map[string]func(*djob.JobRun, *djob.JobAction){
		"version":           func(r *djob.JobRun, _ *djob.JobAction) { r.Definition.HandlerVersion = "2" },
		"different handler": func(r *djob.JobRun, _ *djob.JobAction) { r.Definition.Handler = "worker" },
		"unbound":           func(r *djob.JobRun, _ *djob.JobAction) { r.Binding = nil },
		"pending action":    func(r *djob.JobRun, a *djob.JobAction) { r.PendingAction = a },
		"missing wait":      func(r *djob.JobRun, _ *djob.JobAction) { r.WakeAt = time.Time{} },
		"wrong key":         func(r *djob.JobRun, _ *djob.JobAction) { r.WaitKey = OperationKey("other") },
		"forged deadline":   func(r *djob.JobRun, _ *djob.JobAction) { r.CreatedAt = r.CreatedAt.Add(time.Minute) },
		"wrong phase": func(r *djob.JobRun, _ *djob.JobAction) {
			r.State = []byte(`{"id":"export-17","phase":"submit","deadline":"1970-01-01T00:02:40Z"}`)
		},
		"wrong tenant":    func(_ *djob.JobRun, a *djob.JobAction) { a.TenantID = "other" },
		"wrong run":       func(_ *djob.JobRun, a *djob.JobAction) { a.RunID = "other" },
		"lost session":    func(_ *djob.JobRun, a *djob.JobAction) { a.SessionLost = true },
		"unknown":         func(_ *djob.JobRun, a *djob.JobAction) { a.Status = djob.EffectUnknown },
		"wrong sequence":  func(_ *djob.JobRun, a *djob.JobAction) { a.Sequence = 2 },
		"not submit":      func(_ *djob.JobRun, a *djob.JobAction) { a.Operation = "reconcile" },
		"changed payload": func(_ *djob.JobRun, a *djob.JobAction) { a.Input = nil },
		"wrong ID":        func(_ *djob.JobRun, a *djob.JobAction) { a.Result = []byte(`{"id":"other","status":"pending"}`) },
		"duplicate ID": func(_ *djob.JobRun, a *djob.JobAction) {
			a.Result = []byte(`{"id":"other","id":"export-17","status":"pending"}`)
		},
		"ambiguous": func(_ *djob.JobRun, a *djob.JobAction) {
			a.Result = []byte(`{"id":"export-17","status":"pending","result":"YQ=="}`)
		},
		"terminal": func(_ *djob.JobRun, a *djob.JobAction) { a.Result = []byte(`{"id":"export-17","status":"succeeded"}`) },
	} {
		t.Run(name, func(t *testing.T) {
			run, action := v.Run, a
			change(&run, &action)
			if deadline, ok := AcceptedOperationDeadline(run, action, id); ok || !deadline.IsZero() {
				t.Fatalf("accepted invalid evidence: %v", deadline)
			}
		})
	}
	// A provider-controlled notification ID does not select a handler action.
	v.Event = &djob.JobEvent{Key: OperationKey(id), ID: OperationHintID(id, OperationCancelID(id))}
	operationStep(t, &v, "reconcile", djob.EffectSucceeded, pendingReport)
}
