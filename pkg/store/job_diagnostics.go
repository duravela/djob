package store

import (
	"errors"
	"time"

	"github.com/duravela/djob/pkg/db"
)

// JobDiagnostics keeps snapshot replacement outside the entire observation.
func (s *Store) JobDiagnostics(tenant, runID string, after []byte, limit int, platform bool, now time.Time) (db.JobDiagnosticsPage, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	select {
	case <-s.stopC:
		return db.JobDiagnosticsPage{}, errors.New("job diagnostics unavailable")
	default:
	}
	if s.db == nil || s.failure != nil {
		return db.JobDiagnosticsPage{}, errors.New("job diagnostics unavailable")
	}
	return s.db.JobDiagnostics(tenant, runID, after, limit, platform, now)
}
