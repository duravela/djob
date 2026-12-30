// Copyright (c) 2026 Sebastian Kaiser
// SPDX-License-Identifier: Apache-2.0

package conversation

import (
	"context"
	"fmt"

	"github.com/duravela/djob/sdk/go"
)

// LaunchControlled installs the authenticated caller as controller at revision
// one in the launch transaction. Paused launches cannot race a first claim.
func (c *Client) LaunchControlled(ctx context.Context, req Request, runID string, launch djob.ControlledLaunch) (*Handle, error) {
	if !validID(runID) || !validID(launch.DefinitionID) || launch.DefinitionRevision == 0 {
		return nil, fmt.Errorf("controlled launch requires a run and pinned definition")
	}
	h := &Handle{client: c, runID: runID}
	if err := h.Control(ctx, req, djob.JobControlChange{Launch: &launch}); err != nil {
		return nil, err
	}
	return h, nil
}

// Interaction reads the control revision, pending pause, phase, authenticated
// controller, handover and dependency state from one replica snapshot.
func (h *Handle) Interaction(ctx context.Context) (djob.Interaction, error) {
	var out djob.Interaction
	if err := h.client.post(ctx, "interaction", map[string]string{"tenant_id": h.client.tenant, "run_id": h.runID}, &out); err != nil {
		return djob.Interaction{}, err
	}
	if out.TenantID != h.client.tenant || out.RunID != h.runID || out.Status == "" {
		return djob.Interaction{}, fmt.Errorf("interaction does not match run")
	}
	return out, nil
}

// Control commits one revision-checked change. Use Signal and Cancel fields
// here for controller-owned jobs. An acknowledgement confirms acceptance,
// not completion. Retry a lost receipt with the exact request and change.
func (h *Handle) Control(ctx context.Context, req Request, change djob.JobControlChange) error {
	if !validID(req.ID) || len(req.ID) > 240 || req.At.IsZero() {
		return fmt.Errorf("valid request ID and timestamp are required")
	}
	req.At = req.At.UTC()
	var ack struct {
		ID        string    `json:"request_id"`
		Reference reference `json:"reference"`
	}
	if err := h.client.post(ctx, "control", map[string]any{"tenant_id": h.client.tenant, "run_id": h.runID, "command": req, "change": change}, &ack); err != nil {
		return err
	}
	if ack.ID != req.ID || ack.Reference != (reference{Kind: "RUN", Tenant: h.client.tenant, ID: h.runID}) {
		return fmt.Errorf("control acknowledgement does not match request")
	}
	return nil
}

// Pause requests a fence against further actions. An in-flight authorization
// may still complete. Use AwaitPaused to observe the checkpoint.
func (h *Handle) Pause(ctx context.Context, req Request, rev uint64) error {
	return h.Control(ctx, req, djob.JobControlChange{ExpectedRevision: rev, Pause: true})
}

func pauseObserved(status djob.JobStatus, revision, minRevision uint64, requested bool) (bool, error) {
	if status.Terminal() {
		return false, fmt.Errorf("job ended before pause was observed: %s", status)
	}
	if revision < minRevision {
		return false, nil
	}
	if !requested {
		return false, fmt.Errorf("pause is no longer pending")
	}
	return status == djob.JobPaused, nil
}

// AwaitPaused waits for an acknowledged pause at or beyond minRevision. A
// superseding resume or terminal outcome ends the wait with an error.
func (h *Handle) AwaitPaused(ctx context.Context, minRevision uint64) (djob.Interaction, error) {
	return waitUntil(ctx, h, func(o *Observation) (djob.Interaction, bool, error) {
		if o != nil {
			// A lagging detail read must not undo an observed stop or resume.
			if ready, err := pauseObserved(o.Status, o.ControlRevision, minRevision, o.PauseRequested); !ready || err != nil {
				return djob.Interaction{}, false, err
			}
		}
		v, err := h.Interaction(ctx)
		if err != nil {
			return v, false, err
		}
		if o != nil && (v.Control.Revision < o.ControlRevision || v.Step < o.Step) {
			return v, false, nil
		}
		ready, err := pauseObserved(v.Status, v.Control.Revision, minRevision, v.Control.PauseRequested)
		return v, ready, err
	})
}

// Resume rechecks the original event, dependency and absolute timer.
func (h *Handle) Resume(ctx context.Context, req Request, rev uint64) error {
	return h.Control(ctx, req, djob.JobControlChange{ExpectedRevision: rev, Resume: true})
}

// Handover atomically transfers command authority and bounded application
// context. The recipient must independently have tenant writer access.
func (h *Handle) Handover(ctx context.Context, req Request, rev uint64, to string, data []byte) error {
	if !validID(to) {
		return fmt.Errorf("invalid controller")
	}
	return h.Control(ctx, req, djob.JobControlChange{ExpectedRevision: rev, Handover: &djob.JobHandover{Controller: to, Context: data}})
}

// DependOn links an existing job or atomically spawns its prerequisite when
// both a definition ID and revision are supplied.
func (h *Handle) DependOn(ctx context.Context, req Request, rev uint64, dependency djob.DependencyRequest) error {
	return h.Control(ctx, req, djob.JobControlChange{ExpectedRevision: rev, Dependency: &dependency})
}

func (h *Handle) SetPhase(ctx context.Context, req Request, rev uint64, phase djob.JobPhase) error {
	return h.Control(ctx, req, djob.JobControlChange{ExpectedRevision: rev, Phase: &phase})
}
