// Copyright (c) 2026 Sebastian Kaiser
// SPDX-License-Identifier: Apache-2.0

package djob

import "time"

// JobControlState is independent of the handler's checkpoint and the worker's
// attempt. A nil control means revision zero, with normal tenant permissions.
type JobControlState struct {
	Callback       *OperationCallbackGrant `json:"callback,omitempty"`
	Revision       uint64                  `json:"revision,string"`
	PauseRequested bool                    `json:"pause_requested"`
	Controller     string                  `json:"controller,omitempty"`
	Handover       []byte                  `json:"handover,omitempty"`
	Phase          *JobPhase               `json:"phase,omitempty"`
	ChangedBy      string                  `json:"changed_by"`
	ChangedAt      time.Time               `json:"changed_at"`
}

// JobPhase adds constraints for the next claim. Definition, group and binding
// constraints always apply, even when Resources is empty.
type JobPhase struct {
	Name      string   `json:"name"`
	Resources []string `json:"resources,omitempty"`
}

// JobControlChange carries exactly one operation. Signals and cancellation
// check the revision but do not change it. All other changes increment it.
type JobControlChange struct {
	GrantCallback    *OperationCallbackTarget `json:"grant_callback,omitempty"`
	RevokeCallback   bool                     `json:"revoke_callback,omitempty"`
	ExpectedRevision uint64                   `json:"expected_revision,string"`
	Launch           *ControlledLaunch        `json:"launch,omitempty"`
	Pause            bool                     `json:"pause,omitempty"`
	Resume           bool                     `json:"resume,omitempty"`
	Handover         *JobHandover             `json:"handover,omitempty"`
	Phase            *JobPhase                `json:"phase,omitempty"`
	Dependency       *DependencyRequest       `json:"dependency,omitempty"`
	Signal           *JobMessage              `json:"signal,omitempty"`
	Cancel           *JobCancellation         `json:"cancel,omitempty"`
	// OperatorCancel requires the tenant operator role and an audit reason.
	OperatorCancel *JobCancellation `json:"operator_cancel,omitempty"`
}

type ControlledLaunch struct {
	DefinitionID       string `json:"definition_id"`
	DefinitionRevision uint64 `json:"definition_revision,string"`
	Paused             bool   `json:"paused,omitempty"`
}

type JobHandover struct {
	Controller string `json:"controller"`
	Context    []byte `json:"context,omitempty"`
}

type JobMessage struct {
	EventID string `json:"event_id"`
	Key     string `json:"key"`
	Data    []byte `json:"data,omitempty"`
}

type JobCancellation struct {
	Reason string `json:"reason"`
}

// Interaction is the controller-side view. It contains no worker credentials,
// driver configuration or live session objects.
type Interaction struct {
	TenantID     string          `json:"tenant_id"`
	RunID        string          `json:"run_id"`
	Status       JobStatus       `json:"status"`
	Step         uint64          `json:"step,string"`
	Control      JobControlState `json:"control"`
	Resources    []string        `json:"resources,omitempty"`
	OwnerPresent bool            `json:"owner_present"`
	ParentID     string          `json:"parent_id,omitempty"`
	Dependency   *JobDependency  `json:"dependency,omitempty"`
}
