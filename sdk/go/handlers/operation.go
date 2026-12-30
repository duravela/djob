// Copyright (c) 2026 Sebastian Kaiser
// SPDX-License-Identifier: Apache-2.0

package handlers

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/duravela/djob/sdk/go"
)

// OperationInput pins the asynchronous driver contract. Timeout includes
// admission and suspension. Zero PollInterval selects callbacks plus a final
// reconciliation. Enabling AllowCancelSignal trusts all run signal producers
// to request remote cancellation. Local job cancellation remains independent.
type OperationInput struct {
	Payload           []byte        `json:"payload,omitempty"`
	Timeout           time.Duration `json:"timeout_ns"`
	PollInterval      time.Duration `json:"poll_interval_ns,omitempty"`
	AllowCancelSignal bool          `json:"allow_cancel_signal,omitempty"`
	CancelOnTimeout   bool          `json:"cancel_on_timeout,omitempty"`
	// ReleaseOnWait permits a fresh driver and new resource claim after each
	// wait. Use only when the remote operation needs no continuing exclusion.
	ReleaseOnWait bool `json:"release_on_wait,omitempty"`
	// ReserveOnWait closes the driver and returns the worker while keeping
	// the operation's logical pool allocations. It excludes ReleaseOnWait.
	ReserveOnWait bool `json:"reserve_on_wait,omitempty"`
}

// OperationRef is the complete input for poll, reconcile and cancel. A submit
// receives the pinned Payload directly. Drivers must scope IDs to the binding.
type OperationRef struct {
	ID string `json:"id"`
}

// OperationReport is the driver's JSON response. Acknowledgements for submit
// and cancel use "pending". Only poll and reconcile can establish a terminal
// outcome of "succeeded", "failed" or "cancelled".
type OperationReport struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	Result []byte `json:"result,omitempty"`
	Error  string `json:"error,omitempty"`
}

// OperationState is the version 1 checkpoint stored in JobRun.State.
type OperationState struct {
	ID              string    `json:"id,omitempty"`
	Phase           string    `json:"phase"`
	Deadline        time.Time `json:"deadline"`
	CancelRequested bool      `json:"cancel_requested,omitempty"`
}

// OperationKey identifies the operation's run-scoped inbox. A signal is
// a hint to query the pinned driver. Its payload cannot assert completion.
func OperationKey(id string) string {
	return fmt.Sprintf("operation/1/%x", sha256.Sum256([]byte(id)))
}

// OperationCancelID is reserved for an empty cancellation request when the
// definition explicitly enables it. Reusing the ID deduplicates redelivery.
func OperationCancelID(id string) string { return OperationKey(id) + "/cancel" }

func validOperationID(id string) bool {
	return validOperation(id) && !strings.ContainsAny(id, "\x00\r\n\ufffd")
}

// OperationDeadline derives the operation/1 deadline from the pinned input
// and creation time. The controller checks it independently of the worker's
// checkpoint before dispatching submit. Follow-up actions can run later.
func OperationDeadline(run djob.JobRun) (time.Time, error) {
	_, deadline, err := operationConfig(run)
	return deadline, err
}

func operationConfig(run djob.JobRun) (OperationInput, time.Time, error) {
	var cfg OperationInput
	ok := decodeConversation(run.Definition.Input, map[string]any{
		"payload": &cfg.Payload, "timeout_ns": &cfg.Timeout, "poll_interval_ns": &cfg.PollInterval,
		"allow_cancel_signal": &cfg.AllowCancelSignal, "cancel_on_timeout": &cfg.CancelOnTimeout,
		"release_on_wait": &cfg.ReleaseOnWait, "reserve_on_wait": &cfg.ReserveOnWait,
	})
	if cfg.ReleaseOnWait && cfg.ReserveOnWait {
		return OperationInput{}, time.Time{}, fmt.Errorf("operation cannot both release and reserve on wait")
	}
	if !ok || cfg.Timeout <= 0 || cfg.PollInterval < 0 || run.Binding == nil || run.CreatedAt.IsZero() {
		return OperationInput{}, time.Time{}, fmt.Errorf("operation requires a binding, positive timeout_ns and nonnegative poll_interval_ns")
	}
	deadline := run.CreatedAt.Add(cfg.Timeout).UTC()
	if deadline.Year() > 9999 {
		return OperationInput{}, time.Time{}, fmt.Errorf("operation deadline exceeds timestamp range")
	}
	return cfg, deadline, nil
}

func operation(v djob.View) (djob.Decision, error) {
	run := v.Run
	cfg, deadline, err := operationConfig(run)
	if err != nil {
		return djob.Decision{}, err
	}
	if v.Now.IsZero() {
		return djob.Decision{}, fmt.Errorf("operation requires a decision time")
	}
	if run.Step == 0 && run.ActionCount == 0 && len(run.State) == 0 && run.PendingAction == nil && run.WaitKey == "" && run.WakeAt.IsZero() {
		state := OperationState{Deadline: deadline}
		if v.Event != nil {
			// A controller may gate the initial submission on a prerequisite.
			// Consume its completion with the decision, keeping input pinned.
			dependency, err := djob.DecodeJobDependency(v.Event)
			if err != nil || dependency.Status != djob.JobSucceeded {
				return state.finish(djob.JobFailed, nil, "operation prerequisite did not succeed"), nil
			}
		}
		if !v.Now.Before(deadline) {
			return state.finish(djob.JobFailed, nil, "operation deadline elapsed before submission"), nil
		}
		return state.decision("submit", djob.Decision{Kind: djob.JobDoAction, Operation: "submit", Input: cfg.Payload}), nil
	}

	// Never infer an unsubmitted operation from missing checkpoint data.
	var state OperationState
	ok := decodeConversation(run.State, map[string]any{
		"id": &state.ID, "phase": &state.Phase, "deadline": &state.Deadline, "cancel_requested": &state.CancelRequested,
	})
	if !ok || !state.Deadline.Equal(deadline) || run.Step == 0 || run.ActionCount == 0 ||
		(state.Phase != "submit" && !validOperationID(state.ID)) {
		return OperationState{Deadline: deadline}.unknown("invalid operation checkpoint"), nil
	}
	if state.Phase == "wait" {
		return state.wakeup(v, cfg), nil
	}
	return state.observe(v, cfg), nil
}

// Every action records its phase with authorization. This value receiver
// keeps the previous checkpoint intact until that transition commits.
func (s OperationState) decision(phase string, d djob.Decision) djob.Decision {
	s.Phase = phase
	d.State, _ = json.Marshal(s) // validated timestamp, strings and booleans
	return d
}

func (s OperationState) finish(status djob.JobStatus, result []byte, message string) djob.Decision {
	return s.decision("done", djob.Decision{Kind: djob.JobComplete, Status: status, Result: result, Error: message})
}

func (s OperationState) unknown(reason string) djob.Decision {
	return s.finish(djob.JobUnknown, nil, reason)
}

func (s OperationState) action(name string) djob.Decision {
	if name == "cancel" {
		s.CancelRequested = true
	}
	data, _ := json.Marshal(OperationRef{ID: s.ID})
	return s.decision(name, djob.Decision{Kind: djob.JobDoAction, Operation: name, Input: data})
}

func (s OperationState) atDeadline(cfg OperationInput) djob.Decision {
	if cfg.CancelOnTimeout && !s.CancelRequested {
		return s.action("cancel")
	}
	if s.Phase == "reconcile" {
		return s.unknown("operation still pending at deadline")
	}
	return s.action("reconcile")
}

func (s OperationState) wakeup(v djob.View, cfg OperationInput) djob.Decision {
	run := v.Run
	if run.PendingAction != nil || run.WaitKey != OperationKey(s.ID) || run.WakeAt.IsZero() ||
		(v.Event != nil && v.Event.Key != run.WaitKey) || (v.Event == nil && v.Now.Before(run.WakeAt)) {
		return s.unknown("invalid operation wakeup")
	}
	if !v.Now.Before(s.Deadline) {
		return s.atDeadline(cfg)
	}
	if v.Event != nil {
		if cfg.AllowCancelSignal && !s.CancelRequested && v.Event.ID == OperationCancelID(s.ID) && len(v.Event.Data) == 0 {
			return s.action("cancel")
		}
		return s.action("reconcile")
	}
	if cfg.PollInterval == 0 {
		return s.unknown("unexpected operation poll")
	}
	return s.action("poll")
}

func (s OperationState) observe(v djob.View, cfg OperationInput) djob.Decision {
	run := v.Run
	a := run.PendingAction
	if a == nil || a.Sequence != run.ActionCount || a.Operation != s.Phase || run.WaitKey != "" || !run.WakeAt.IsZero() || v.Event != nil {
		return s.unknown("invalid operation action checkpoint")
	}
	switch s.Phase {
	case "submit":
		if a.Sequence != 1 || s.ID != "" || s.CancelRequested {
			return s.unknown("invalid operation submission checkpoint")
		}
	case "cancel", "reconcile", "poll":
		if a.Sequence == 1 || (s.Phase == "cancel" && !s.CancelRequested) {
			return s.unknown("invalid operation observation checkpoint")
		}
	default:
		return s.unknown("invalid operation phase")
	}
	switch a.Status {
	case djob.EffectFailed:
		switch s.Phase {
		case "poll", "cancel":
			return s.action("reconcile")
		case "submit":
			return s.finish(djob.JobFailed, nil, a.Error)
		}
		return s.unknown("operation reconciliation failed")
	case djob.EffectSucceeded:
	default:
		return s.unknown("operation effect is unresolved")
	}
	var report OperationReport
	ok := decodeConversation(a.Result, map[string]any{
		"id": &report.ID, "status": &report.Status, "result": &report.Result, "error": &report.Error,
	})
	if !ok || !validOperationID(report.ID) || (s.ID != "" && report.ID != s.ID) {
		return s.unknown("invalid or mismatched operation report")
	}
	s.ID = report.ID
	if (s.Phase == "submit" || s.Phase == "cancel") && report.Status != "pending" {
		return s.unknown("expected an operation acknowledgement")
	}
	switch report.Status {
	case "succeeded", "failed", "cancelled":
		return s.finish(djob.JobStatus(report.Status), report.Result, report.Error)
	case "pending":
		if len(report.Result) != 0 || report.Error != "" {
			return s.unknown("ambiguous pending operation report")
		}
	default:
		return s.unknown("unrecognized operation status")
	}
	if !v.Now.Before(s.Deadline) {
		return s.atDeadline(cfg)
	}
	if s.Phase == "cancel" {
		return s.action("reconcile")
	}
	// Driver cleanup before a wait consumes part of this interval.
	wakeAt := s.Deadline
	if poll := v.Now.Add(cfg.PollInterval); cfg.PollInterval > 0 && poll.Before(wakeAt) {
		wakeAt = poll
	}
	kind := djob.JobWait
	if cfg.ReleaseOnWait {
		kind = djob.JobWaitRelease
	} else if cfg.ReserveOnWait {
		kind = djob.JobWaitReserve
	}
	return s.decision("wait", djob.Decision{Kind: kind, WaitKey: OperationKey(s.ID), WakeAt: wakeAt})
}
