package store

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/commit"
	"github.com/duravela/djob/pkg/db"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/stretchr/testify/require"
)

func watchRun(t *testing.T, s *Store, tenant, run string) (<-chan struct{}, func()) {
	t.Helper()
	ch, release, err := s.WatchJob(tenant, run)
	require.NoError(t, err)
	t.Cleanup(release)
	return ch, release
}

func checkJobWake(t *testing.T, ch <-chan struct{}, expect bool) {
	t.Helper()
	select {
	case <-ch:
		require.True(t, expect, "unrelated or uncommitted write woke a job")
	default:
		require.False(t, expect, "committed change missed")
	}
}

func TestWatchJobRegistrationCommitAndCoalescing(t *testing.T) {
	s, proposals, commits := newTestJobQueue(t)
	at := time.Now().UTC()
	var index uint64
	apply := func(id string, j db.JobCommand) {
		t.Helper()
		reply := proposeStateAsync(s, t.Context(), db.StateCommand{At: at, RequestID: id, Job: &j})
		data := receiveProposal(t, proposals)
		index++
		applyCommit(t, commits, &commit.Commit{Entries: []commit.Entry{{Index: index, Data: data}}})
		require.NoError(t, receiveStateReply(t, reply).err)
	}
	apply("tenant", db.JobCommand{PutTenant: &db.PutJobTenant{Tenant: db.JobTenant{ID: "t"}}})
	apply("def", db.JobCommand{PutDefinition: &db.PutJobDefinition{Definition: db.JobDefinition{TenantID: "t", ID: "job", Runtime: db.StepRuntime, Handler: "test", HandlerVersion: "1"}}})
	launch := func(id string) db.JobCommand {
		return db.JobCommand{Launch: &db.LaunchJob{TenantID: "t", DefinitionID: "job", DefinitionRevision: 1, RunID: id}}
	}
	run := "p/c"
	first, releaseFirst := watchRun(t, s, "t", run)
	other, _ := watchRun(t, s, "t/p", "c")
	second, releaseSecond := watchRun(t, s, "t", run)
	require.Equal(t, first, second)
	_, applied, revision, err := s.ObserveJob("t", run)
	require.Error(t, err)
	require.Equal(t, index, applied)
	require.Zero(t, revision)
	// A mutation is not observable until applied, even when registered
	// after proposal submission and before the successful commit.
	proposal := launch(run)
	reply := proposeStateAsync(s, t.Context(), db.StateCommand{At: at, RequestID: "parent", Job: &proposal})
	data := receiveProposal(t, proposals)
	third, releaseThird := watchRun(t, s, "t", run)
	checkJobWake(t, first, false)
	index++
	applyCommit(t, commits, &commit.Commit{Entries: []commit.Entry{{Index: index, Data: data}}})
	require.NoError(t, receiveStateReply(t, reply).err)
	for _, ch := range []<-chan struct{}{first, second, third} {
		checkJobWake(t, ch, true)
	}
	row, applied, revision, err := s.ObserveJob("t", run)
	require.NoError(t, err)
	require.Equal(t, db.JobReady, row.Status)
	require.Equal(t, index, applied)
	require.Equal(t, index, revision)
	// Late releases from the previous generation must leave this one live.
	fresh, _ := watchRun(t, s, "t", run)
	releaseFirst()
	releaseSecond()
	releaseThird()
	apply("parent", proposal)
	apply("child", launch("child"))
	checkJobWake(t, fresh, false)
	child, _ := watchRun(t, s, "t", "child")
	apply("link", db.JobCommand{Control: &db.ControlJob{
		TenantID: "t", RunID: run, Actor: "writer", Change: djob.JobControlChange{Dependency: &djob.DependencyRequest{RunID: "child"}},
	}})
	checkJobWake(t, fresh, true)
	checkJobWake(t, child, true)
	// The child's cancellation wakes its parent via the indirect deposit.
	parent, _ := watchRun(t, s, "t", run)
	apply("cancel", db.JobCommand{Cancel: &db.CancelJob{TenantID: "t", RunID: "child", Reason: "abandoned"}})
	checkJobWake(t, parent, true)
	_, _, revision, err = s.ObserveJob("t", run)
	require.NoError(t, err)
	require.Equal(t, index, revision)
	v, _, _, err := s.ObserveJob("t", "child")
	require.NoError(t, err)
	deleted, _ := watchRun(t, s, "t", "child")
	apply("purge", db.JobCommand{Purge: &db.PurgeJob{TenantID: "t", RunID: "child", ExpectedStep: v.Step, FinishedBefore: at, Actor: "ops", Reason: "retire", BatchSize: 1}})
	checkJobWake(t, deleted, true)
	_, applied, _, err = s.ObserveJob("t", "child")
	require.Error(t, err)
	require.Equal(t, index, applied)
	checkJobWake(t, other, false)
	require.Empty(t, proposals, "holding watches must not submit commands")
}

func TestWatchJobBoundAndConcurrentCleanup(t *testing.T) {
	s, _, _ := newTestJobQueue(t)
	_, _, err := s.WatchJob("", "run")
	require.Error(t, err)
	releases := make([]func(), MaxJobWatchers)
	for i := range releases {
		_, releases[i], err = s.WatchJob("t", fmt.Sprint(i%8))
		require.NoError(t, err)
	}
	ch, release, err := s.WatchJob("t", "additional")
	require.ErrorIs(t, err, ErrWatchLimit)
	require.Nil(t, ch)
	require.Nil(t, release)
	releases[0]()
	releases[0]()
	replacement, done := watchRun(t, s, "t", "additional")
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			for j := i; j < len(releases); j += 8 {
				releases[j]()
				releases[j]()
			}
		})
	}
	s.Stop()
	wg.Wait()
	checkJobWake(t, replacement, true)
	done()
	_, _, err = s.WatchJob("t", "run")
	require.ErrorIs(t, err, ErrWatchUnavailable)
	_, _, _, err = s.ObserveJob("t", "run")
	require.ErrorIs(t, err, ErrWatchUnavailable)
	require.Empty(t, s.jobWatches)
	require.Zero(t, s.jobWatchers)
}

func TestWatchJobRechecksInstalledSnapshotAndFailure(t *testing.T) {
	s, _, commits := newTestJobQueue(t)
	source, _, origin := newTestJobQueue(t)
	applyCommit(t, origin, &commit.Commit{Entries: []commit.Entry{{Index: 10}}})
	data, err := source.SnapshotAt(10)
	require.NoError(t, err)
	ch, _ := watchRun(t, s, "t", "r")
	applyCommit(t, commits, &commit.Commit{Snapshot: &commit.Snapshot{Data: data, Index: 10}})
	checkJobWake(t, ch, true)
	fresh, _ := watchRun(t, s, "t", "r")
	applyCommit(t, commits, &commit.Commit{Snapshot: &commit.Snapshot{Data: data, Index: 10}})
	checkJobWake(t, fresh, false)
	require.Error(t, s.RecoverFromSnapshot([]byte("invalid")))
	checkJobWake(t, fresh, false)
	require.NoError(t, s.RecoverFromSnapshot(data))
	checkJobWake(t, fresh, true)
	last, _ := watchRun(t, s, "t", "r")
	s.fail(fmt.Errorf("replication stopped"))
	checkJobWake(t, last, true)
	_, _, err = s.WatchJob("t", "r")
	require.ErrorIs(t, err, ErrWatchUnavailable)
}
