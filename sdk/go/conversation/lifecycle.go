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

// LifecycleSettings reads the tenant policy and usage from one controller.
// The two reads may lag a policy change or a recent admission.
func (c *Client) LifecycleSettings(ctx context.Context) (djob.JobLifecycleSettings, error) {
	var out djob.JobLifecycleSettings
	if err := c.post(ctx, "lifecycle", map[string]string{"tenant_id": c.tenant}, &out); err != nil {
		return djob.JobLifecycleSettings{}, err
	}
	if out.Policy.TenantID != c.tenant || out.Usage.TenantID != c.tenant {
		return djob.JobLifecycleSettings{}, fmt.Errorf("lifecycle settings do not match tenant")
	}
	return out, nil
}

// LifecycleAudit reads an accepted operator change using its original
// request ID. A lagging replica can return 404 after a successful change.
func (c *Client) LifecycleAudit(ctx context.Context, requestID string) (djob.JobLifecycleAudit, error) {
	if !validID(requestID) || len(requestID) > 240 {
		return djob.JobLifecycleAudit{}, fmt.Errorf("a valid lifecycle request ID is required")
	}
	var out djob.JobLifecycleAudit
	if err := c.post(ctx, "lifecycle/audit", map[string]string{"tenant_id": c.tenant, "request_id": requestID}, &out); err != nil {
		return djob.JobLifecycleAudit{}, err
	}
	if out.TenantID != c.tenant || out.RequestID != requestID || !validID(out.Actor) ||
		out.At.IsZero() || out.Revision == 0 || strings.TrimSpace(out.Reason) == "" {
		return djob.JobLifecycleAudit{}, fmt.Errorf("lifecycle audit does not match request")
	}
	switch out.Operation {
	case "policy":
		if out.RunID != "" || out.Policy == nil || out.Policy.TenantID != c.tenant || out.Policy.Revision != out.Revision {
			return djob.JobLifecycleAudit{}, fmt.Errorf("lifecycle audit does not match policy")
		}
	case "extend", "revoke", "adopt":
		if !validID(out.RunID) || out.Policy != nil || out.ExpiresAt.IsZero() || out.Status == "" {
			return djob.JobLifecycleAudit{}, fmt.Errorf("lifecycle audit requires a run grant")
		}
	default:
		return djob.JobLifecycleAudit{}, fmt.Errorf("unknown lifecycle audit operation")
	}
	return out, nil
}

// Lifecycle reads the pinned policy and counters for this run. Check Legacy
// before accessing Lifecycle. Observation alone grants no execution authority.
func (h *Handle) Lifecycle(ctx context.Context) (djob.JobLifecycleSnapshot, error) {
	var out djob.JobLifecycleSnapshot
	if err := h.client.post(ctx, "lifecycle", map[string]string{"tenant_id": h.client.tenant, "run_id": h.runID}, &out); err != nil {
		return djob.JobLifecycleSnapshot{}, err
	}
	if out.TenantID != h.client.tenant || out.RunID != h.runID || out.Status == "" ||
		out.Legacy != (out.Lifecycle == nil) || (out.Lifecycle != nil && out.Lifecycle.Policy.TenantID != out.TenantID) {
		return djob.JobLifecycleSnapshot{}, fmt.Errorf("lifecycle does not match run")
	}
	return out, nil
}

// SetLifecyclePolicy replaces the tenant policy under its current revision.
// Only a platform operator can change the tenant's limits.
func (c *Client) SetLifecyclePolicy(ctx context.Context, req Request, expected uint64, policy djob.JobLifecyclePolicy, reason string) error {
	if (policy.TenantID != "" && policy.TenantID != c.tenant) || (policy.Revision != 0 && policy.Revision != expected) {
		return fmt.Errorf("policy does not match tenant or expected revision")
	}
	if policy.GrantDefinitionID != "" && !validID(policy.GrantDefinitionID) {
		return fmt.Errorf("invalid grant definition ID")
	}
	policy.TenantID, policy.Revision = "", 0
	return c.changeLifecycle(ctx, req, "", djob.JobLifecycleChange{ExpectedRevision: expected, Policy: &policy, Reason: reason})
}

// AdoptLifecycle applies the current tenant policy to a legacy live run.
// Only a platform operator can adopt an existing run, at grant revision zero.
func (h *Handle) AdoptLifecycle(ctx context.Context, req Request, reason string) error {
	return h.client.changeLifecycle(ctx, req, h.runID, djob.JobLifecycleChange{Adopt: true, Reason: reason})
}

// RenewLifecycle requests a bounded extension for an eligible run. The
// revision belongs to the lifecycle grant, independently of job control.
func (h *Handle) RenewLifecycle(ctx context.Context, req Request, expected uint64, extend time.Duration, reason string) error {
	if extend <= 0 {
		return fmt.Errorf("a positive lifecycle extension is required")
	}
	return h.client.changeLifecycle(ctx, req, h.runID, djob.JobLifecycleChange{ExpectedRevision: expected, Extend: extend, Reason: reason})
}

// RevokeLifecycle stops new work. Previously authorized effects may still
// require settlement, cleanup and operator resolution.
func (h *Handle) RevokeLifecycle(ctx context.Context, req Request, expected uint64, reason string) error {
	return h.client.changeLifecycle(ctx, req, h.runID, djob.JobLifecycleChange{ExpectedRevision: expected, Revoke: true, Reason: reason})
}

func (c *Client) changeLifecycle(ctx context.Context, req Request, runID string, change djob.JobLifecycleChange) error {
	if !validID(req.ID) || len(req.ID) > 240 || req.At.IsZero() || strings.TrimSpace(change.Reason) == "" ||
		!utf8.ValidString(change.Reason) || len(change.Reason) > 4096 {
		return fmt.Errorf("lifecycle changes require a request ID, timestamp and reason")
	}
	req.At = req.At.UTC()
	q := map[string]any{"tenant_id": c.tenant, "command": req, "change": change}
	if runID != "" {
		q["run_id"] = runID
	}
	var ack struct {
		ID       string `json:"request_id"`
		TenantID string `json:"tenant_id"`
		RunID    string `json:"run_id"`
	}
	if err := c.post(ctx, "lifecycle/change", q, &ack); err != nil {
		return err
	}
	if ack.ID != req.ID || ack.TenantID != c.tenant || ack.RunID != runID {
		return fmt.Errorf("lifecycle acknowledgement does not match request")
	}
	return nil
}
