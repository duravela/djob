// Copyright (c) 2026 Sebastian Kaiser
// SPDX-License-Identifier: Apache-2.0

package conversation

import (
	"context"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/duravela/djob/sdk/go"
)

// Observation describes a committed run on one replica. The cursor identifies
// this observation and confers no execution permission. Multiple transitions
// can be coalesced. Read History for individual retained records.
type Observation struct {
	TenantID            string            `json:"tenant_id"`
	RunID               string            `json:"run_id"`
	Cursor              string            `json:"cursor"`
	Changed             bool              `json:"changed"`
	Status              djob.JobStatus    `json:"status"`
	Step                uint64            `json:"step,string"`
	Definition          Definition        `json:"definition"`
	ActionCount         uint64            `json:"action_count,string"`
	AttemptCount        uint64            `json:"attempt_count,string"`
	ControlRevision     uint64            `json:"control_revision,string"`
	PauseRequested      bool              `json:"pause_requested"`
	CancelRequested     bool              `json:"cancel_requested"`
	PendingActionStatus djob.EffectStatus `json:"pending_action_status,omitempty"`
	GrantRevision       uint64            `json:"grant_revision,string"`
	Deadline            time.Time         `json:"deadline,omitzero"`
	ExpiryCause         string            `json:"expiry_cause,omitempty"`
	WakeAt              time.Time         `json:"wake_at,omitzero"`
}

// WithResumableWaits returns a copy whose new handles use the controller's
// wait endpoint for Await, AwaitResult, AwaitReply and AwaitPaused. Existing
// handles and the original client retain their behavior. Upgrade controllers
// first. Errors, including a missing endpoint, are returned to the caller.
func (c *Client) WithResumableWaits() *Client {
	next := *c
	next.resumableWaits = true
	return &next
}

// WaitForChange reads the current state immediately for an empty cursor.
// Pass the previous cursor to wait up to five seconds for a newer state.
// Changed is false on a quiet timeout. After a lost response, reuse the last
// processed cursor. Cancelling ctx only stops this read.
func (h *Handle) WaitForChange(ctx context.Context, cursor string) (Observation, error) {
	return h.waitForChange(ctx, cursor, 0)
}

// WaitForChangeWithin sets a server wait of 1 to 5000 whole milliseconds.
// The caller's context bounds the entire exchange including transport time.
func (h *Handle) WaitForChangeWithin(ctx context.Context, cursor string, wait time.Duration) (Observation, error) {
	if wait < time.Millisecond || wait > 5*time.Second || wait%time.Millisecond != 0 {
		return Observation{}, fmt.Errorf("wait must be 1 to 5000 whole milliseconds")
	}
	return h.waitForChange(ctx, cursor, wait.Milliseconds())
}

func validWaitCursor(cursor string) bool {
	return len(cursor) <= 4096 && utf8.ValidString(cursor) && strings.TrimSpace(cursor) != ""
}

func (h *Handle) waitForChange(ctx context.Context, cursor string, ms int64) (Observation, error) {
	if cursor != "" && !validWaitCursor(cursor) {
		return Observation{}, fmt.Errorf("invalid job cursor")
	}
	req := struct {
		TenantID string `json:"tenant_id"`
		RunID    string `json:"run_id"`
		Cursor   string `json:"cursor,omitempty"`
		WaitMS   int64  `json:"wait_ms,omitempty"`
	}{h.client.tenant, h.runID, cursor, ms}
	var reply struct {
		Observation
		// Distinguish an explicit quiet timeout from an incomplete response.
		Changed *bool `json:"changed"`
	}
	if err := h.client.post(ctx, "wait", req, &reply); err != nil {
		return Observation{}, err
	}
	o := reply.Observation
	if o.TenantID != req.TenantID || o.RunID != req.RunID || !validWaitCursor(o.Cursor) ||
		reply.Changed == nil || *reply.Changed != (o.Cursor != cursor) ||
		!validID(o.Definition.ID) || !validID(o.Definition.Handler) || !validID(o.Definition.Version) || o.Definition.Revision == 0 {
		return Observation{}, fmt.Errorf("job observation does not match request")
	}
	o.Changed = *reply.Changed
	switch o.Status {
	case djob.JobReady, djob.JobRunning, djob.JobWaiting, djob.JobPaused, djob.JobSucceeded, djob.JobCancelled, djob.JobFailed, djob.JobUnknown:
	default:
		return Observation{}, fmt.Errorf("invalid observed job status")
	}
	switch o.PendingActionStatus {
	case "":
	case djob.EffectAuthorized, djob.EffectSucceeded, djob.EffectFailed, djob.EffectUnknown:
		if o.ActionCount == 0 {
			return Observation{}, fmt.Errorf("observed pending action without an action")
		}
	default:
		return Observation{}, fmt.Errorf("invalid observed action status")
	}
	return o, nil
}

// Obtain a cursor before any separate detail read. If a change races the read,
// the next wait still uses that cursor. A quiet timeout also permits another
// detail read when the previous one reached a lagging replica.
func waitUntil[T any](ctx context.Context, h *Handle, read func(*Observation) (T, bool, error)) (T, error) {
	var zero T
	var prev *Observation
	for {
		if h.client.resumableWaits {
			cursor := ""
			if prev != nil {
				cursor = prev.Cursor
			}
			o, err := h.WaitForChange(ctx, cursor)
			if err != nil {
				return zero, err
			}
			if prev != nil && (o.Definition != prev.Definition || o.Step < prev.Step ||
				o.ActionCount < prev.ActionCount || o.AttemptCount < prev.AttemptCount ||
				o.ControlRevision < prev.ControlRevision || o.GrantRevision < prev.GrantRevision) {
				return zero, fmt.Errorf("inconsistent observation while waiting for job")
			}
			prev = &o
		}
		value, done, err := read(prev)
		if err != nil || done {
			return value, err
		}
		if prev == nil {
			select {
			case <-ctx.Done():
				return zero, ctx.Err()
			case <-time.After(250 * time.Millisecond):
			}
		}
	}
}
