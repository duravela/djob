package store

import (
	"fmt"

	"github.com/duravela/djob/pkg/db"
)

const maxProposalBytes = 8 << 20
const maxPendingProposalBytes = 32 << 20

// Bound encoded proposals awaiting handoff or acknowledgement. This does not
// include transient encoding allocations, Raft-owned copies or snapshot data.
func (s *Store) reserveProposal(size int) (func(), error) {
	return s.reserveProposalWithin(size, maxPendingProposalBytes)
}

func (s *Store) reserveStateProposal(size int, command db.StateCommand) (func(), error) {
	if j := command.Job; j != nil {
		// Signals and checkpoints can grow retained history even when they
		// do not create new work. Only settlement and leases use the reserve.
		return s.reserveClassifiedProposal(size, j.RecoveryWork() || j.Renew != nil)
	}
	// Preserve conventional channel leases, completion and recovery.
	return s.reserveClassifiedProposal(size, !command.NeedsAdmission())
}

// Keep room for a maximum-sized result or cleanup proposal even when new
// admissions saturate the shared pool. The original total bound still applies.
func (s *Store) reserveClassifiedProposal(size int, recovery bool) (func(), error) {
	if recovery {
		return s.reserveProposal(size)
	}
	return s.reserveProposalWithin(size, maxPendingProposalBytes-maxProposalBytes)
}

func (s *Store) reserveProposalWithin(size, ceiling int) (func(), error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if size > maxProposalBytes {
		return nil, &db.CommandRejection{Code: "invalid", Message: fmt.Sprintf("encoded proposal exceeds %d bytes", maxProposalBytes)}
	}
	if s.pendingProposalBytes+size > ceiling {
		return nil, &db.CommandRejection{Code: "backpressure", Message: "pending proposal byte budget exhausted; retry the identical request"}
	}
	s.pendingProposalBytes += size
	return func() { s.mu.Lock(); s.pendingProposalBytes -= size; s.mu.Unlock() }, nil
}
