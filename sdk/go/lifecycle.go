// Copyright (c) 2026 Sebastian Kaiser
// SPDX-License-Identifier: Apache-2.0

package djob

import "time"

// JobLifecyclePolicy is a platform operator's per-tenant admission policy.
// Durations use nanoseconds. Individual run limits are pinned at launch.
// The tenant ceilings are read again when admitting growth.
type JobLifecyclePolicy struct {
	TenantID              string        `json:"tenant_id,omitempty"`
	Revision              uint64        `json:"revision,string,omitempty"`
	Class                 string        `json:"class"`
	GrantDefinitionID     string        `json:"grant_definition_id,omitempty"`
	MaxLifetime           time.Duration `json:"max_lifetime_ns"`
	MaxIdleTime           time.Duration `json:"max_idle_time_ns"`
	MaxPauseTime          time.Duration `json:"max_pause_time_ns"`
	MaxResourceHoldTime   time.Duration `json:"max_resource_hold_time_ns"`
	MinPollInterval       time.Duration `json:"min_poll_interval_ns"`
	MaxActions            uint64        `json:"max_actions,string"`
	MaxAttempts           uint64        `json:"max_attempts,string"`
	MaxSteps              uint64        `json:"max_steps,string"`
	MaxDescendants        uint64        `json:"max_descendants,string"`
	MaxHistoryBytes       uint64        `json:"max_history_bytes,string"`
	MaxRunning            uint64        `json:"max_running,string"`
	MaxPaused             uint64        `json:"max_paused,string"`
	MaxPending            uint64        `json:"max_pending,string"`
	MaxHeldResources      uint64        `json:"max_held_resources,string"`
	MaxTenantActions      uint64        `json:"max_tenant_actions,string"`
	MaxTenantHistoryBytes uint64        `json:"max_tenant_history_bytes,string"`
}

// DefaultJobLifecyclePolicy is the v28 profile. An empty grant definition
// makes all definitions finite. Zero never disables a bound.
func DefaultJobLifecyclePolicy() JobLifecyclePolicy {
	return JobLifecyclePolicy{
		Class: "finite", MaxLifetime: 24 * time.Hour, MaxIdleTime: 6 * time.Hour,
		MaxPauseTime: time.Hour, MaxResourceHoldTime: 30 * time.Minute, MinPollInterval: time.Second,
		MaxActions: 10000, MaxAttempts: 10000, MaxSteps: 50000, MaxDescendants: 128,
		MaxHistoryBytes: 256 << 20, MaxRunning: 64, MaxPaused: 256, MaxPending: 4096,
		MaxHeldResources: 128, MaxTenantActions: 1000000, MaxTenantHistoryBytes: 16 << 30,
	}
}

// JobLifecycleChange selects exactly one audited operator mutation.
// Extend is relative to the existing grant and bounded by a fresh grant window.
type JobLifecycleChange struct {
	ExpectedRevision uint64              `json:"expected_revision,string"`
	Reason           string              `json:"reason"`
	Policy           *JobLifecyclePolicy `json:"policy,omitempty"`
	Extend           time.Duration       `json:"extend_ns,omitempty"`
	Revoke           bool                `json:"revoke,omitempty"`
	Adopt            bool                `json:"adopt,omitempty"`
}

// JobLifecycle is independent of the worker lease and the interactive
// control revision. Deadline is the earliest applicable stop time.
type JobLifecycle struct {
	Policy       JobLifecyclePolicy `json:"policy"`
	Revision     uint64             `json:"revision,string"`
	StartedAt    time.Time          `json:"started_at"`
	ExpiresAt    time.Time          `json:"expires_at"`
	Deadline     time.Time          `json:"deadline"`
	LastProgress time.Time          `json:"last_progress"`
	PausedAt     time.Time          `json:"paused_at,omitzero"`
	HeldAt       time.Time          `json:"held_at,omitzero"`
	NextPollAt   time.Time          `json:"next_poll_at,omitzero"`
	HistoryBytes uint64             `json:"history_bytes,string"`
	RootID       string             `json:"root_id"`
	Elapsed      bool               `json:"elapsed"`
	Stopped      bool               `json:"stopped"`
	Reason       string             `json:"reason,omitempty"`
	// ExpiryCause is immutable once observed. Empty for active, explicitly
	// revoked and historical grants with no recorded expiry cause.
	ExpiryCause string `json:"expiry_cause,omitempty"`
}

// JobLifecycleUsage counts governed runs and charged history in one tenant.
type JobLifecycleUsage struct {
	TenantID      string `json:"tenant_id"`
	Running       uint64 `json:"running,string"`
	Paused        uint64 `json:"paused,string"`
	Pending       uint64 `json:"pending,string"`
	HeldResources uint64 `json:"held_resources,string"`
	Actions       uint64 `json:"actions,string"`
	HistoryBytes  uint64 `json:"history_bytes,string"`
}
