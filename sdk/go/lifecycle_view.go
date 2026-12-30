// Copyright (c) 2026 Sebastian Kaiser
// SPDX-License-Identifier: Apache-2.0

package djob

import "time"

// JobLifecycleSettings combines two local observations. Usage can change
// independently of the policy revision and never authorizes admission.
type JobLifecycleSettings struct {
	Policy JobLifecyclePolicy `json:"policy"`
	Usage  JobLifecycleUsage  `json:"usage"`
}

// JobLifecycleSnapshot reports one run's pinned lifecycle and durable counters.
// Legacy is true when the run has no lifecycle record.
type JobLifecycleSnapshot struct {
	TenantID     string        `json:"tenant_id"`
	RunID        string        `json:"run_id"`
	Status       JobStatus     `json:"status"`
	Step         uint64        `json:"step,string"`
	AttemptCount uint64        `json:"attempt_count,string"`
	ActionCount  uint64        `json:"action_count,string"`
	Legacy       bool          `json:"legacy"`
	Lifecycle    *JobLifecycle `json:"lifecycle,omitempty"`
}

// JobLifecycleAudit identifies one accepted change by its original API
// request ID. Actor is the subject authenticated by the controller.
type JobLifecycleAudit struct {
	TenantID  string              `json:"tenant_id"`
	RunID     string              `json:"run_id,omitempty"`
	RequestID string              `json:"request_id"`
	At        time.Time           `json:"at"`
	Actor     string              `json:"actor"`
	Reason    string              `json:"reason"`
	Operation string              `json:"operation"`
	Revision  uint64              `json:"revision,string"`
	Policy    *JobLifecyclePolicy `json:"policy,omitempty"`
	Status    JobStatus           `json:"status,omitempty"`
	ExpiresAt time.Time           `json:"expires_at,omitzero"`
}
