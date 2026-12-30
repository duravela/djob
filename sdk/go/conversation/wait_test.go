// Copyright (c) 2026 Sebastian Kaiser
// SPDX-License-Identifier: Apache-2.0

package conversation

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/duravela/djob/sdk/go"
)

func waitSample(cursor string, status djob.JobStatus) Observation {
	return Observation{
		TenantID: "t", RunID: "r", Cursor: cursor, Changed: true,
		Definition: Definition{ID: "d", Revision: 9, Handler: "operation", Version: "1"},
		Status:     status, Step: 4, AttemptCount: 1,
	}
}

func checkWaitRequest(t *testing.T, r *http.Request, cursor string, ms int) {
	t.Helper()
	var q struct {
		Tenant string `json:"tenant_id"`
		Run    string `json:"run_id"`
		Cursor string `json:"cursor"`
		MS     int    `json:"wait_ms"`
	}
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(&q); err != nil || r.Method != http.MethodPost || r.URL.Path != "/api/jobs/v1/wait" ||
		r.Header.Get("Authorization") != "Bearer reader" || q.Tenant != "t" || q.Run != "r" || q.Cursor != cursor || q.MS != ms {
		t.Errorf("unexpected observation request %s %s %+v, %v", r.Method, r.URL.Path, q, err)
	}
}

func TestWaitForChangeResumeTimeoutAndReconnect(t *testing.T) {
	var calls atomic.Int32
	initial := waitSample("first", djob.JobWaiting)
	initial.Step = 1<<55 + 1
	initial.GrantRevision = 7
	initial.ControlRevision = 3
	initial.WakeAt = time.Unix(1000, 0).UTC()
	initial.Deadline = initial.WakeAt.Add(time.Hour)
	h := handleFixture(t, func(w http.ResponseWriter, r *http.Request) {
		o := initial
		switch calls.Add(1) {
		case 1:
			checkWaitRequest(t, r, "", 0)
		case 2:
			checkWaitRequest(t, r, "first", 1)
			o.Changed = false
		case 3:
			checkWaitRequest(t, r, "first", 5000)
			io.WriteString(w, `{"cursor":"unprocessed"`)
			return
		case 4:
			checkWaitRequest(t, r, "first", 0)
			o.Cursor = "second"
			o.Status = djob.JobPaused
			o.PauseRequested = true
			o.ControlRevision++
		default:
			t.Error("unexpected retry")
		}
		json.NewEncoder(w).Encode(o)
	})
	ctx := t.Context()
	first, err := h.WaitForChange(ctx, "")
	if err != nil || first != initial {
		t.Fatalf("first %+v: %v", first, err)
	}
	quiet, err := h.WaitForChangeWithin(ctx, first.Cursor, time.Millisecond)
	if err != nil || quiet.Changed || quiet.Cursor != first.Cursor {
		t.Fatalf("quiet %+v: %v", quiet, err)
	}
	lost, err := h.WaitForChangeWithin(ctx, quiet.Cursor, 5*time.Second)
	if err == nil || lost.Cursor != "" || calls.Load() != 3 {
		t.Fatalf("lost response advanced state %+v: %v", lost, err)
	}
	next, err := h.WaitForChange(ctx, quiet.Cursor)
	if err != nil || !next.Changed || next.Cursor != "second" || next.Step != first.Step || next.ControlRevision != 4 || !next.PauseRequested {
		t.Fatalf("resume %+v: %v", next, err)
	}
}

func TestWaitForChangeInvalidRequestAndResponse(t *testing.T) {
	h := handleFixture(t, func(w http.ResponseWriter, r *http.Request) { t.Error("invalid request sent") })
	for _, wait := range []time.Duration{-time.Millisecond, 0, 1, time.Millisecond + 1, 5*time.Second + 1} {
		if _, err := h.WaitForChangeWithin(t.Context(), "cursor", wait); err == nil {
			t.Errorf("accepted wait %s", wait)
		}
	}
	for _, cursor := range []string{" ", "\xff", strings.Repeat("x", 4097)} {
		if _, err := h.WaitForChange(t.Context(), cursor); err == nil {
			t.Error("accepted invalid cursor")
		}
	}
	for name, edit := range map[string]func(*Observation){
		"tenant":         func(o *Observation) { o.TenantID = "other" },
		"run":            func(o *Observation) { o.RunID = "other" },
		"empty":          func(o *Observation) { o.Cursor = "" },
		"unchanged":      func(o *Observation) { o.Changed = false },
		"same":           func(o *Observation) { o.Cursor = "first" },
		"definition":     func(o *Observation) { o.Definition.Revision = 0 },
		"handler":        func(o *Observation) { o.Definition.Version = "" },
		"job status":     func(o *Observation) { o.Status = "not-a-state" },
		"action status":  func(o *Observation) { o.PendingActionStatus = "not-an-effect"; o.ActionCount = 1 },
		"action missing": func(o *Observation) { o.PendingActionStatus = djob.EffectSucceeded },
	} {
		t.Run(name, func(t *testing.T) {
			o := waitSample("second", djob.JobWaiting)
			edit(&o)
			h := handleFixture(t, func(w http.ResponseWriter, r *http.Request) { json.NewEncoder(w).Encode(o) })
			if got, err := h.WaitForChange(t.Context(), "first"); err == nil || got.Cursor != "" {
				t.Fatalf("accepted %+v", got)
			}
		})
	}
	h = handleFixture(t, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"tenant_id":"t","run_id":"r","cursor":"first","status":"waiting","definition":{"id":"d","revision":"9","handler":"operation","handler_version":"1"}}`)
	})
	if _, err := h.WaitForChange(t.Context(), "first"); err == nil {
		t.Fatal("missing changed interpreted as a timeout")
	}
}

func TestWaitForChangePropagatesAdmissionAndCursorErrors(t *testing.T) {
	for _, code := range []int{400, 403, 404, 409, 429, 503} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			var calls atomic.Int32
			h := handleFixture(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				checkWaitRequest(t, r, "", 0)
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(code)
			})
			c := h.client.WithResumableWaits()
			if c == h.client || h.client.resumableWaits {
				t.Fatal("original client changed")
			}
			_, err := (&Handle{client: c, runID: h.ID()}).AwaitResult(t.Context())
			var ae *APIError
			if !errors.As(err, &ae) || ae.StatusCode != code || (ae.RetryAfter == time.Second) != (code == 429) || calls.Load() != 1 {
				t.Fatalf("unexpected error %v after %d calls", err, calls.Load())
			}
		})
	}
}

func TestWaitForChangeCancelsOnlyTheRead(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var calls atomic.Int32
	h := handleFixture(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		checkWaitRequest(t, r, "saved", 0)
		cancel()
		<-r.Context().Done()
	})
	if _, err := h.WaitForChange(ctx, "saved"); !errors.Is(err, context.Canceled) || calls.Load() != 1 {
		t.Fatalf("cancel returned %v", err)
	}
}

func TestAwaitResumableCoalescesQuietReadsAndRejectsStaleOutcome(t *testing.T) {
	for _, method := range []string{"get", "result"} {
		t.Run(method, func(t *testing.T) {
			var calls atomic.Int32
			h := handleFixture(t, func(w http.ResponseWriter, r *http.Request) {
				n := calls.Add(1)
				o := waitSample("first", djob.JobWaiting)
				switch n {
				case 1:
					checkWaitRequest(t, r, "", 0)
				case 2:
					checkWaitRequest(t, r, "first", 0)
					o.Changed = false
				case 3, 5:
					cursor := "first"
					if n == 5 {
						cursor = "done"
					}
					checkWaitRequest(t, r, cursor, 0)
					o.Status, o.Cursor, o.Step, o.Changed = djob.JobSucceeded, "done", 7, n == 3
				case 4, 6:
					if r.URL.Path != "/api/jobs/v1/"+method {
						t.Errorf("unexpected detail path %s", r.URL.Path)
					}
					detail := Snapshot{Run: Run{ID: "r", Definition: o.Definition, Status: djob.JobSucceeded}, Step: 7, Result: []byte("ready")}
					if n == 4 {
						detail.Step, detail.Status, detail.Result = 6, djob.JobUnknown, nil
					}
					json.NewEncoder(w).Encode(map[string]any{"reference": reference{Kind: "RUN", Tenant: "t", ID: "r"}, "run": detail})
					return
				default:
					t.Error("unexpected extra request")
					w.WriteHeader(500)
					return
				}
				json.NewEncoder(w).Encode(o)
			})
			h.client = h.client.WithResumableWaits()
			if method == "result" {
				v, err := h.AwaitResult(t.Context())
				if err != nil || string(v.Result) != "ready" || v.Step != 7 {
					t.Fatalf("result %+v: %v", v, err)
				}
			} else {
				v, err := h.Await(t.Context())
				if err != nil || string(v.Result) != "ready" || v.Step != 7 {
					t.Fatalf("run %+v: %v", v, err)
				}
			}
			if calls.Load() != 6 {
				t.Fatalf("expected 6 calls, got %d", calls.Load())
			}
		})
	}
}

func TestAwaitResumableProtectsPinnedProgress(t *testing.T) {
	for _, change := range []string{"lower step", "changed definition"} {
		t.Run(change, func(t *testing.T) {
			var calls atomic.Int32
			h := handleFixture(t, func(w http.ResponseWriter, r *http.Request) {
				o := waitSample("first", djob.JobWaiting)
				switch calls.Add(1) {
				case 1:
				case 2:
					o.Cursor = "second"
					if change == "lower step" {
						o.Step--
					} else {
						o.Definition.Revision++
					}
				default:
					w.WriteHeader(500)
					return
				}
				json.NewEncoder(w).Encode(o)
			})
			h.client = h.client.WithResumableWaits()
			if _, err := h.AwaitResult(t.Context()); err == nil || calls.Load() != 2 {
				t.Fatalf("progress check failed %v", err)
			}
		})
	}
}

func TestAwaitResumableReplyRequiresOutcome(t *testing.T) {
	var calls atomic.Int32
	h := handleFixture(t, func(w http.ResponseWriter, r *http.Request) {
		o := waitSample("before", djob.JobRunning)
		o.ActionCount = 1
		switch calls.Add(1) {
		case 1:
			checkWaitRequest(t, r, "", 0)
			o.PendingActionStatus = djob.EffectAuthorized
		case 2:
			checkWaitRequest(t, r, "before", 0)
			o.PendingActionStatus, o.Cursor = djob.EffectUnknown, "after"
		case 3:
			if r.URL.Path != "/api/jobs/v1/get" {
				t.Errorf("expected action lookup, got %s", r.URL.Path)
			}
			io.WriteString(w, `{"reference":{"kind":"ACTION","tenant_id":"t","run_id":"r","sequence":"1"},"action":{"run_id":"r","sequence":"1","status":"unknown"}}`)
			return
		case 4:
			checkWaitRequest(t, r, "", 0)
			o.Status = djob.JobUnknown
		default:
			w.WriteHeader(500)
			return
		}
		json.NewEncoder(w).Encode(o)
	})
	h.client = h.client.WithResumableWaits()
	a, err := h.AwaitReply(t.Context(), 1)
	if err != nil || a.Status != djob.EffectUnknown {
		t.Fatalf("reply %+v: %v", a, err)
	}
	if _, err = h.AwaitReply(t.Context(), 2); !errors.Is(err, ErrNoReply) {
		t.Fatalf("missing action %v", err)
	}
}

func TestAwaitResumablePausedRequiresCurrentAcknowledgement(t *testing.T) {
	var calls atomic.Int32
	h := handleFixture(t, func(w http.ResponseWriter, r *http.Request) {
		o := waitSample("pause", djob.JobPaused)
		o.ControlRevision = 3
		o.PauseRequested = true
		switch calls.Add(1) {
		case 1:
			checkWaitRequest(t, r, "", 0)
			o.Status = djob.JobRunning
			o.Cursor = "intent"
		case 2:
			checkWaitRequest(t, r, "intent", 0)
		case 3, 5:
			if r.URL.Path != "/api/jobs/v1/interaction" {
				t.Errorf("unexpected %s", r.URL.Path)
			}
			v := djob.Interaction{TenantID: "t", RunID: "r", Step: o.Step, Status: o.Status, Control: djob.JobControlState{Revision: 3, PauseRequested: true}}
			if calls.Load() == 3 {
				v.Control.Revision = 2
			}
			json.NewEncoder(w).Encode(v)
			return
		case 4:
			checkWaitRequest(t, r, "pause", 0)
			o.Changed = false
		case 6:
			checkWaitRequest(t, r, "", 0)
			o.Status, o.PauseRequested, o.ControlRevision = djob.JobRunning, false, 4
		default:
			w.WriteHeader(500)
			return
		}
		json.NewEncoder(w).Encode(o)
	})
	h.client = h.client.WithResumableWaits()
	got, err := h.AwaitPaused(t.Context(), 3)
	if err != nil || got.Control.Revision != 3 {
		t.Fatalf("pause %+v: %v", got, err)
	}
	if _, err = h.AwaitPaused(t.Context(), 3); err == nil || calls.Load() != 6 {
		t.Fatalf("superseded pause %v", err)
	}
}
