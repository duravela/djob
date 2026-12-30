// Copyright (c) 2026 Sebastian Kaiser
// SPDX-License-Identifier: Apache-2.0

package handlers

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/duravela/djob/sdk/go"
)

const pendingReport = `{"id":"export-17","status":"pending"}`

func operationView(t *testing.T, cfg OperationInput) djob.View {
	t.Helper()
	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(100, 0).UTC()
	return djob.View{Now: now, Run: djob.JobRun{
		CreatedAt: now, Binding: &djob.JobBinding{}, Definition: djob.JobDefinition{Input: data},
	}}
}

// Advance the pure handler one decision with an explicit clock and a
// synthetic, already-recorded driver observation.
func operationStep(t *testing.T, v *djob.View, want string, status djob.EffectStatus, report string) djob.Decision {
	t.Helper()
	d, err := operation(*v)
	if err != nil {
		t.Fatal(err)
	}
	got := string(d.Kind)
	if d.Kind == djob.JobDoAction {
		got = d.Operation
	}
	if got != want {
		t.Fatalf("wanted %s, got %s (%s)", want, got, d.Error)
	}
	run := &v.Run
	run.Step++
	run.State, run.PendingAction, run.WaitKey, run.WakeAt = d.State, nil, "", time.Time{}
	v.Event = nil
	if d.Kind == djob.JobDoAction {
		run.ActionCount++
		run.PendingAction = &djob.JobAction{Sequence: run.ActionCount, Operation: d.Operation, Status: status, Result: []byte(report)}
		if d.Operation != "submit" && string(d.Input) != `{"id":"export-17"}` {
			t.Fatalf("invalid operation reference %q", d.Input)
		}
	}
	if d.Kind == djob.JobWait || d.Kind == djob.JobWaitRelease || d.Kind == djob.JobWaitReserve {
		if d.WaitFor != 0 || !d.WakeAt.After(v.Now) {
			t.Fatalf("expected a future absolute wake time, got %+v", d)
		}
		run.WaitKey, run.WakeAt = d.WaitKey, d.WakeAt
	}
	return d
}

func TestOperationDeadlineUsesPinnedInput(t *testing.T) {
	v := operationView(t, OperationInput{Timeout: time.Minute})
	v.Run.State = []byte(`{"phase":"submit","deadline":"2100-01-01T00:00:00Z"}`)
	deadline, err := OperationDeadline(v.Run)
	if err != nil || !deadline.Equal(v.Run.CreatedAt.Add(time.Minute)) {
		t.Fatalf("unexpected submission deadline %v, error %v", deadline, err)
	}
	v.Run.Definition.Input = []byte(`{"timeout_ns":1,"timeout_ns":9999}`)
	if deadline, err = OperationDeadline(v.Run); err == nil || !deadline.IsZero() {
		t.Fatalf("accepted ambiguous deadline %v, error %v", deadline, err)
	}
}

func TestOperationPollDeadlineAndReconciliation(t *testing.T) {
	v := operationView(t, OperationInput{Payload: []byte("job"), Timeout: 5 * time.Second, PollInterval: 3 * time.Second})
	if d := operationStep(t, &v, "submit", djob.EffectSucceeded, pendingReport); string(d.Input) != "job" {
		t.Fatalf("submit input %q", d.Input)
	}
	if d := operationStep(t, &v, "wait", "", ""); !d.WakeAt.Equal(v.Now.Add(3*time.Second)) || d.WaitKey != OperationKey("export-17") {
		t.Fatalf("incorrect wait %+v", d)
	}
	v.Now = v.Run.WakeAt
	operationStep(t, &v, "poll", djob.EffectFailed, "")
	operationStep(t, &v, "reconcile", djob.EffectSucceeded, pendingReport)
	if d := operationStep(t, &v, "wait", "", ""); !d.WakeAt.Equal(v.Run.CreatedAt.Add(5 * time.Second)) {
		t.Fatalf("poll advanced deadline %+v", d)
	}
	v.Now = v.Run.WakeAt
	operationStep(t, &v, "reconcile", djob.EffectSucceeded, pendingReport)
	if d := operationStep(t, &v, "complete", "", ""); d.Status != djob.JobUnknown {
		t.Fatalf("deadline implied a known outcome %+v", d)
	}
}

func TestOperationReleaseTimersAccountForSubmissionTime(t *testing.T) {
	for _, poll := range []time.Duration{0, time.Second, time.Minute} {
		v := operationView(t, OperationInput{Timeout: 5 * time.Second, PollInterval: poll, ReleaseOnWait: true})
		operationStep(t, &v, "submit", djob.EffectSucceeded, pendingReport)
		v.Now = v.Now.Add(3 * time.Second)
		d := operationStep(t, &v, string(djob.JobWaitRelease), "", "")
		want := v.Run.CreatedAt.Add(5 * time.Second)
		if poll == time.Second {
			want = v.Now.Add(poll)
		}
		if !d.WakeAt.Equal(want) {
			t.Fatalf("poll interval %s: got wake %s, want %s", poll, d.WakeAt, want)
		}
	}
}

func TestOperationCancellationAcknowledgementIsNotCompletion(t *testing.T) {
	for _, byDeadline := range []bool{false, true} {
		v := operationView(t, OperationInput{Timeout: time.Hour, AllowCancelSignal: true, CancelOnTimeout: true})
		operationStep(t, &v, "submit", djob.EffectSucceeded, pendingReport)
		operationStep(t, &v, "wait", "", "")
		signal := &djob.JobEvent{ID: OperationCancelID("export-17"), Key: v.Run.WaitKey}
		if byDeadline {
			v.Now = v.Run.WakeAt
		} else {
			v.Event = signal
		}
		operationStep(t, &v, "cancel", djob.EffectSucceeded, pendingReport)
		if !byDeadline {
			operationStep(t, &v, "reconcile", djob.EffectSucceeded, pendingReport)
			operationStep(t, &v, "wait", "", "")
			v.Now, v.Event = v.Run.WakeAt, signal // neither path can cancel twice
		}
		operationStep(t, &v, "reconcile", djob.EffectSucceeded, `{"id":"export-17","status":"succeeded","result":"b2s="}`)
		d := operationStep(t, &v, "complete", "", "")
		if d.Status != djob.JobSucceeded || string(d.Result) != "ok" {
			t.Fatalf("completion race lost %+v", d)
		}
	}
}

func TestOperationSignalIsOnlyAWakeupByDefault(t *testing.T) {
	for _, tc := range []struct {
		effect djob.EffectStatus
		data   string
		want   djob.JobStatus
	}{
		{djob.EffectSucceeded, `{"id":"export-17","status":"failed","error":"backend rejected"}`, djob.JobFailed},
		{djob.EffectSucceeded, `{"id":"export-17","status":"cancelled"}`, djob.JobCancelled},
		{djob.EffectSucceeded, `{"id":"other","status":"succeeded"}`, djob.JobUnknown},
		{djob.EffectSucceeded, `{"id":"export-17","status":"failed","status":"succeeded"}`, djob.JobUnknown},
		{djob.EffectSucceeded, `{"id":"export-17","status":"pending","error":"contradiction"}`, djob.JobUnknown},
		{djob.EffectSucceeded, `{"id":"export-17","status":"pending"} {}`, djob.JobUnknown},
		{djob.EffectFailed, "", djob.JobUnknown},
		{djob.EffectUnknown, pendingReport, djob.JobUnknown},
	} {
		v := operationView(t, OperationInput{Timeout: time.Hour})
		operationStep(t, &v, "submit", djob.EffectSucceeded, pendingReport)
		operationStep(t, &v, "wait", "", "")
		v.Event = &djob.JobEvent{ID: OperationCancelID("export-17"), Key: v.Run.WaitKey}
		operationStep(t, &v, "reconcile", tc.effect, tc.data)
		d := operationStep(t, &v, "complete", "", "")
		if d.Status != tc.want {
			t.Fatalf("unexpected result %+v for %+v", d, tc)
		}
	}
}

func TestOperationDoesNotResubmitOrAcceptInvalidCheckpoints(t *testing.T) {
	for _, tc := range []struct {
		effect djob.EffectStatus
		data   string
		want   djob.JobStatus
	}{
		{djob.EffectFailed, "", djob.JobFailed},
		{djob.EffectUnknown, pendingReport, djob.JobUnknown},
		{djob.EffectSucceeded, "", djob.JobUnknown},
		{djob.EffectSucceeded, `{"id":"export-17","status":"succeeded"}`, djob.JobUnknown},
		{djob.EffectSucceeded, `{"id":"","status":"pending"}`, djob.JobUnknown},
		{djob.EffectSucceeded, `{"id":"\ud800","status":"pending"}`, djob.JobUnknown},
	} {
		v := operationView(t, OperationInput{Timeout: time.Hour})
		operationStep(t, &v, "submit", tc.effect, tc.data)
		if d := operationStep(t, &v, "complete", "", ""); d.Status != tc.want {
			t.Fatalf("unexpected result %+v for %+v", d, tc)
		}
	}
	for name, damage := range map[string]func(*djob.View){
		"missing state":    func(v *djob.View) { v.Run.State = nil },
		"lost result":      func(v *djob.View) { v.Run.PendingAction = nil },
		"stale result":     func(v *djob.View) { v.Run.PendingAction.Sequence++ },
		"wrong operation":  func(v *djob.View) { v.Run.PendingAction.Operation = "poll" },
		"changed deadline": func(v *djob.View) { v.Run.CreatedAt = v.Run.CreatedAt.Add(time.Second) },
		"duplicate phase": func(v *djob.View) {
			v.Run.State = bytes.Replace(v.Run.State, []byte("{"), []byte(`{"phase":"submit",`), 1)
		},
	} {
		t.Run(name, func(t *testing.T) {
			v := operationView(t, OperationInput{Timeout: time.Hour})
			operationStep(t, &v, "submit", djob.EffectSucceeded, pendingReport)
			damage(&v)
			if d := operationStep(t, &v, "complete", "", ""); d.Status != djob.JobUnknown {
				t.Fatalf("damaged checkpoint produced %+v", d)
			}
		})
	}
}

func TestOperationInvalidDefinitionOrExpiredAdmission(t *testing.T) {
	for _, cfg := range []string{
		`{}`, `{"timeout_ns":-1}`, `{"timeout_ns":100,"poll_interval_ns":-1}`,
		`{"timeout_ns":100,"allow_cancel_signal":true,"allow_cancel_signal":false}`,
		`{"timeout_ns":100,"operation":"override"}`,
	} {
		v := operationView(t, OperationInput{})
		v.Run.Definition.Input = []byte(cfg)
		if d, err := operation(v); err == nil || d.Kind != "" {
			t.Fatalf("accepted %s as %+v", cfg, d)
		}
	}
	v := operationView(t, OperationInput{Timeout: time.Hour})
	v.Now = v.Now.Add(time.Hour)
	if d := operationStep(t, &v, "complete", "", ""); d.Status != djob.JobFailed {
		t.Fatalf("expired launch produced %+v", d)
	}
}

func TestOperationLateSignalCannotBypassDeadlinePolicy(t *testing.T) {
	v := operationView(t, OperationInput{Timeout: time.Hour, AllowCancelSignal: true})
	operationStep(t, &v, "submit", djob.EffectSucceeded, pendingReport)
	operationStep(t, &v, "wait", "", "")
	v.Now = v.Run.WakeAt.Add(time.Hour)
	v.Event = &djob.JobEvent{ID: OperationCancelID("export-17"), Key: v.Run.WaitKey, At: v.Run.CreatedAt}
	operationStep(t, &v, "reconcile", djob.EffectSucceeded, pendingReport)
	if d := operationStep(t, &v, "complete", "", ""); d.Status != djob.JobUnknown {
		t.Fatalf("late signal changed deadline policy %+v", d)
	}
}
