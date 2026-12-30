package store

import (
	"github.com/duravela/djob/pkg/db"
	djob "github.com/duravela/djob/sdk/go"
)

func (s *Store) GetJobLifecyclePolicy(tenant string) (*djob.JobLifecyclePolicy, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.db.GetJobLifecyclePolicy(tenant)
}

func (s *Store) GetJobLifecycleUsage(tenant string) (*djob.JobLifecycleUsage, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.db.GetJobLifecycleUsage(tenant)
}

func (s *Store) ListUnfundedJobClaims(after []byte, limit int) (db.JobRunPage, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.db.ListUnfundedJobClaims(after, limit)
}
