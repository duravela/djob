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
			if j.Resource != nil && j.Resource.State == db.ResourceAvailable {
				return true
			}
			if r := j.Run; r != nil && len(r.Resources) > 0 && r.OwnerID == "" && r.AttemptCount > 0 {
				return true
			}
		}
	}
	return false
}
