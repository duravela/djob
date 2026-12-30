package store

import "github.com/duravela/djob/pkg/db"

// JobResourceChanges broadcasts a coalesced discovery hint after durable
// application. No per-waiter subscription or resource identity is retained.
func (s *Store) JobResourceChanges() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.jobResourceChanges == nil {
		s.jobResourceChanges = make(chan struct{})
	}
	return s.jobResourceChanges
}

func releasedJobResource(results []db.StateResult) bool {
	for _, result := range results {
		if result.Rejection != nil {
			continue
		}
		if c := result.Channel; c != nil && c.State == db.ChannelAvailable {
			return true
		}
		if j := result.Job; j != nil {
			if j.Grant != nil && j.Grant.Allowed {
				return true
			}
			// Pool receipts omit peer allocations. A partial resolution or a
			// reopen can admit one more job even if owners or blocks remain.
			if r := j.Resource; r != nil && r.Maintenance == nil && (r.State == db.ResourceAvailable || r.Spec.Capacity > 1) {
				return true
			}
			if r := j.Run; r != nil && len(r.Resources) > 0 && r.OwnerID == "" && r.AttemptCount > 0 {
				return true
			}
		}
	}
	return false
}
