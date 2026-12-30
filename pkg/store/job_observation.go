package store

import (
	"errors"
	"sync"

	"github.com/duravela/djob/pkg/db"
)

var (
	ErrWatchLimit       = errors.New("job observation capacity exhausted")
	ErrWatchUnavailable = errors.New("job observation unavailable")
)

// MaxJobWatchers bounds registrations, including multiple callers observing
// the same run. HTTP admission additionally limits each tenant and subject.
const MaxJobWatchers = 4096

type jobWatch struct {
	wake chan struct{}
	refs int
}

// ObserveJob reads a single replica. A watch is an optimization, never a
// substitute for reading the committed revision after waking.
func (s *Store) ObserveJob(tenant, runID string) (*db.JobObservation, uint64, uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.watchUnavailable() {
		return nil, 0, 0, ErrWatchUnavailable
	}
	return s.db.ObserveJob(tenant, runID)
}

// WatchJob registers one generation of a coalesced one-shot wakeup. Register
// before reading ObserveJob so a commit cannot fall between read and sleep.
// Always call release, including after cancellation or an immediate response.
// No watch goroutine, ledger entry, worker reservation or lease is required.
func (s *Store) WatchJob(tenant, runID string) (<-chan struct{}, func(), error) {
	key, err := db.ObservationKey(tenant, runID)
	if err != nil {
		return nil, nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.watchUnavailable() {
		return nil, nil, ErrWatchUnavailable
	}
	if s.jobWatchers >= MaxJobWatchers {
		return nil, nil, ErrWatchLimit
	}
	if s.jobWatches == nil {
		s.jobWatches = make(map[db.JobObservationKey]*jobWatch)
	}
	w := s.jobWatches[key]
	if w == nil {
		w = &jobWatch{wake: make(chan struct{})}
		s.jobWatches[key] = w
	}
	w.refs++
	s.jobWatchers++
	release := sync.OnceFunc(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.jobWatchers--
		w.refs--
		if w.refs == 0 && s.jobWatches[key] == w {
			delete(s.jobWatches, key)
		}
	})
	return w.wake, release, nil
}

// These helpers run with the store lock. Never retain a subscription for a
// new generation on behalf of a client still reading the previous one.
func (s *Store) watchUnavailable() bool {
	select {
	case <-s.stopC:
		return true
	default:
		return s.db == nil || s.failure != nil
	}
}

func (s *Store) wakeJob(key db.JobObservationKey) {
	if w := s.jobWatches[key]; w != nil {
		delete(s.jobWatches, key)
		close(w.wake)
	}
}

func (s *Store) wakeAllJobs() {
	for key := range s.jobWatches {
		s.wakeJob(key)
	}
}
