// Copyright (c) 2026 Sebastian Kaiser
// SPDX-License-Identifier: Apache-2.0

package handlers

import (
	"testing"
	"time"

	"github.com/duravela/djob/sdk/go"
)

func TestOperationReservationConfigurationAndWake(t *testing.T) {
	v := operationView(t, OperationInput{ReserveOnWait: true, Timeout: time.Hour, PollInterval: time.Minute})
	v.Run.Definition.Handler, v.Run.Definition.HandlerVersion = "operation", "1"
	if !HasReservationOption(v.Run.Definition) || !OperationReserves(v.Run) {
		t.Fatal("missing explicit reservation contract")
	}
	operationStep(t, &v, "submit", djob.EffectSucceeded, pendingReport)
	wait := operationStep(t, &v, string(djob.JobWaitReserve), "", "")
	if wait.WaitKey != OperationKey("export-17") || !wait.WakeAt.Equal(v.Now.Add(time.Minute)) {
		t.Fatal(wait)
	}
	v.Now = wait.WakeAt
	operationStep(t, &v, "poll", djob.EffectSucceeded, pendingReport)
	operationStep(t, &v, string(djob.JobWaitReserve), "", "")
	v.Event = &djob.JobEvent{ID: "callback", Key: wait.WaitKey, Data: []byte("ignored")}
	operationStep(t, &v, "reconcile", djob.EffectSucceeded, `{"id":"export-17","status":"succeeded"}`)
	if d := operationStep(t, &v, string(djob.JobComplete), "", ""); d.Status != djob.JobSucceeded {
		t.Fatal(d)
	}

	for _, data := range []string{
		`{"timeout_ns":10,"release_on_wait":true,"reserve_on_wait":true}`,
		`{"timeout_ns":10,"reserve_on_wait":true,"reserve_on_wait":false}`,
		`{"reserve_on_wait":true}`,
		`{"timeout_ns":10,"reserve_on_wait":"true"}`,
	} {
		v.Run.Definition.Input = []byte(data)
		if !HasReservationOption(v.Run.Definition) || OperationReserves(v.Run) {
			t.Fatalf("invalid contract %s", data)
		}
		if _, err := OperationDeadline(v.Run); err == nil {
			t.Fatalf("accepted %s", data)
		}
	}
}

func TestOperationReservationEvidence(t *testing.T) {
	for _, tc := range []struct {
		op, json string
		ok       bool
	}{
		{"submit", pendingReport, true}, {"poll", pendingReport, true}, {"cancel", pendingReport, true},
		{"reconcile", `{"id":"export-17","status":"cancelled"}`, true},
		{"poll", `{"id":"export-17","status":"failed","error":"remote error"}`, true},
		{"submit", `{"id":"export-17","status":"succeeded"}`, false},
		{"cancel", `{"id":"export-17","status":"cancelled"}`, false},
		{"poll", `{"id":"other","status":"succeeded"}`, false},
		{"poll", `{"id":"export-17","status":"succeeded","status":"pending"}`, false},
		{"poll", `{"id":"export-17","status":"pending","result":"dA=="}`, false},
		{"reconcile", `{"id":"export-17","status":"pending","error":"inconsistent"}`, false},
		{"reconcile", `{"id":"export-17","status":"ok"}`, false},
		{"callback", pendingReport, false},
	} {
		a := djob.JobAction{Operation: tc.op, Status: djob.EffectSucceeded, Result: []byte(tc.json)}
		if _, ok := OperationReportFor(a, "export-17"); ok != tc.ok {
			t.Errorf("%s %s accepted=%v", tc.op, tc.json, ok)
		}
		a.SessionLost = true
		if _, ok := OperationReportFor(a, "export-17"); ok {
			t.Errorf("accepted lost session: %s", tc.op)
		}
		a.SessionLost = false
		a.Status = djob.EffectUnknown
		if _, ok := OperationReportFor(a, "export-17"); ok {
			t.Errorf("accepted uncertainty: %s", tc.op)
		}
	}
}
