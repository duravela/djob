// Copyright (c) 2026 Sebastian Kaiser
// SPDX-License-Identifier: Apache-2.0

package djob

import (
	"bytes"
	"encoding/json"
	"errors"
	"time"
)

// DependencyWaitKey lets an application checkpoint before a controller chooses
// a prerequisite. Use a wait without a timer or retained ownership. An ordinary
// inbox event on this key is never proof of a child's outcome. Always validate
// the delivered event with DecodeJobDependency.
//
// A handler can request a safe boundary for a child that needs the same
// resource. The engine closes the driver and releases the current reservation
// before a controller can link the prerequisite.
//
//	return djob.Decision{
//	    Kind: djob.JobWaitRelease, WaitKey: djob.DependencyWaitKey,
//	    State: []byte("awaiting-child"),
//	}, nil
//
// On the next invocation validate both the notification and the expected
// child identity. The next committed decision consumes the completion.
//
//	child, err := djob.DecodeJobDependency(view.Event)
//	if err != nil { return djob.Decision{}, err }
//	if child.RunID != expected || child.Status != djob.JobSucceeded {
//	    return djob.Decision{Kind: djob.JobComplete, Status: djob.JobFailed}, nil
//	}
//	return djob.Decision{Kind: djob.JobDoAction, Operation: "publish", Input: child.Result}, nil
const DependencyWaitKey = "djob/dependency/v1"

// DependencyRequest links an existing run in the same tenant. Supplying both a
// definition and its revision instead creates a new child in the same commit.
// RunID is chosen by the caller in either case. A newly spawned child inherits
// the current controller, if any, at its own revision one. Later handovers and
// cancellations on the parent have no authority over the child.
//
// Link at an unowned ready or paused checkpoint without an outstanding action,
// timer or other wait, or at DependencyWaitKey. There is one outstanding slot
// per parent and room for eight waiting parents per prerequisite. The engine
// rejects cycles and refuses to follow more than 32 existing edges to verify
// a proposed link.
type DependencyRequest struct {
	RunID              string `json:"run_id"`
	DefinitionID       string `json:"definition_id,omitempty"`
	DefinitionRevision uint64 `json:"definition_revision,omitempty,string"`
}

// JobDependency is the parent's durable completion slot. Status remains empty
// through uncertain outcomes until a known completion is committed. Result and
// Error are copied at completion, surviving child retention, and cleared when
// the parent consumes the notification. A later link can reuse the slot.
type JobDependency struct {
	RunID              string    `json:"run_id"`
	DefinitionID       string    `json:"definition_id"`
	DefinitionRevision uint64    `json:"definition_revision,string"`
	LinkedAt           time.Time `json:"linked_at"`
	Status             JobStatus `json:"status"`
	Step               uint64    `json:"step,string"`
	Result             []byte    `json:"result,omitempty"`
	Error              string    `json:"error,omitempty"`
	CompletedAt        time.Time `json:"completed_at,omitzero"`
	ConsumedAt         time.Time `json:"consumed_at,omitzero"`
}

// Clone copies the completion payload as well as its metadata.
func (d *JobDependency) Clone() *JobDependency {
	if d == nil {
		return nil
	}
	out := *d
	out.Result = bytes.Clone(d.Result)
	return &out
}

// DecodeJobDependency identifies engine-generated completions in a handler's
// View. Public inbox traffic must have a nonempty key. A failed or cancelled
// prerequisite also delivers a completion. Check Status before proceeding.
func DecodeJobDependency(event *JobEvent) (*JobDependency, error) {
	var d JobDependency
	if event == nil || event.Key != "" || event.ID == "" || !event.ConsumedAt.IsZero() ||
		json.Unmarshal(event.Data, &d) != nil || d.RunID != event.ID ||
		d.CompletedAt.IsZero() || !d.CompletedAt.Equal(event.At) || !d.ConsumedAt.IsZero() ||
		(d.Status != JobSucceeded && d.Status != JobFailed && d.Status != JobCancelled) {
		return nil, errors.New("expected a job dependency completion")
	}
	return &d, nil
}
