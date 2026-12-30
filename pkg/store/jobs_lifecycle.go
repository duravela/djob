package store

import djob "github.com/duravela/djob/sdk/go"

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
