// Copyright (c) 2026 Sebastian Kaiser
// SPDX-License-Identifier: Apache-2.0

package djob

import "time"

// OperationCallbackTarget names a tenant callback principal and the exact
// provider ID from the accepted operation. It conveys no provider result.
type OperationCallbackTarget struct {
	Subject     string `json:"subject"`
	OperationID string `json:"operation_id"`
}

// OperationCallbackGrant.Revision is the control revision at grant time.
// Pause and resume preserve it. Handover and explicit revocation remove it.
type OperationCallbackGrant struct {
	OperationCallbackTarget
	Revision uint64    `json:"revision,string"`
	Deadline time.Time `json:"deadline"`
}
