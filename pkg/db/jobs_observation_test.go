package db

import (
	"bytes"
	"encoding/binary"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/commit"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/stretchr/testify/require"
	"go.etcd.io/bbolt"
)

func observeAt(t *testing.T, q *DB, id string, applied, revision uint64) *JobObservation {
	t.Helper()
	v, a, r, err := q.ObserveJob("t", id)
	require.NoError(t, err)
	require.Equal(t, applied, a)
	require.Equal(t, revision, r)
	require.Equal(t, id, v.ID)
	require.Equal(t, "t", v.TenantID)
	return v
}

func TestJobObservationActivationRebatchAndRollback(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	h.launch("t", "job", "old")
	start := h.index
	old := observeAt(t, h.db, "old", start, start)
	require.Nil(t, old.Lifecycle)
	var snap bytes.Buffer
	require.NoError(t, h.db.Snapshot(&snap))
	replica, cleanup := NewTestDB(t)
	defer cleanup()
	require.NoError(t, replica.RestoreAt(&snap, start))
	entry := func(i uint64, id string, c StateCommand) commit.Entry {
		c.At, c.RequestID, c.JobObservedAt = h.at, id, h.at
		return logEntry(t, i, Command{Type: CmdState, Version: c.CommandVersion(), State: &c})
	}
	// Activation can be a refusal. A legacy run gets one fixed baseline
	// even on a member that replays this entire suffix in a single batch.
	rejected := entry(start+1, "conflict", lifeLaunch("old"))
	launch := entry(start+2, "create", lifeLaunch("r"))
	signal := jc(JobCommand{Signal: &SignalJob{TenantID: "t", RunID: "r", EventID: "early", Key: "ready", Data: []byte("payload")}})
	entries := []commit.Entry{rejected, launch, entry(start+3, "event", signal), entry(start+4, "event", signal), entry(start+5, "redelivery", signal), {Index: start + 9}}
	rolled := h.db.ApplyEntries([]commit.Entry{rejected, launch, logEntry(t, start+3, Command{Type: CmdDeleteJob})})
	require.Error(t, rolled.Error)
	require.Empty(t, rolled.JobChanges)
	require.Equal(t, old, observeAt(t, h.db, "old", start, start))
	for i, e := range entries {
		result := h.db.ApplyEntries([]commit.Entry{e})
		require.NoError(t, result.Error)
		if i == 0 {
			require.NotNil(t, result.StateResults[0].Rejection)
		}
		if i == 1 || i == 2 {
			require.Len(t, result.JobChanges, 1)
		} else {
			require.Empty(t, result.JobChanges)
		}
		require.Equal(t, old, observeAt(t, h.db, "old", e.Index, start+1))
	}
	batch := replica.ApplyEntries(entries)
	require.NoError(t, batch.Error)
	require.Len(t, batch.JobChanges, 2)
	require.Equal(t, batch.StateResults[2], batch.StateResults[3])
	v := observeAt(t, h.db, "r", start+9, start+3)
	require.Zero(t, v.Step)
	require.NotNil(t, v.Lifecycle)
	require.Equal(t, v, observeAt(t, replica, "r", start+9, start+3))
	require.Equal(t, old, observeAt(t, replica, "old", start+9, start+1))
	require.Empty(t, replica.ApplyEntries(entries).JobChanges)
	h.index = start + 9
	restoreDependencyState(t, h)
	require.Equal(t, v, observeAt(t, h.db, "r", h.index, start+3))
	require.Equal(t, old, observeAt(t, h.db, "old", h.index, start+1))
}

func TestJobObservationEffectsAndControlHaveIndependentRevisions(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "group", "job", "binding", "bus")
	lifePolicy(h, "t", djob.DefaultJobLifecyclePolicy())
	h.launch("t", "job", "r")
	owner := h.claimJob("t", "r", "first")
	claim := h.index
	got := observeAt(t, h.db, "r", h.index, claim)
	require.Equal(t, "job", got.Definition.ID)
	require.Equal(t, "test", got.Definition.Handler)
	require.EqualValues(t, 1, got.AttemptCount)
	h.ok(jc(JobCommand{Renew: &RenewJob{JobOwner: owner, LeaseUntil: h.at.Add(2 * time.Minute)}}))
	require.Equal(t, got, observeAt(t, h.db, "r", h.index, claim), "routine heartbeats leave observers asleep")
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobDoAction, Operation: "write", Input: []byte("payload")}}))
	authorized := observeAt(t, h.db, "r", h.index, h.index)
	require.Equal(t, EffectAuthorized, authorized.PendingAction.Status)
	h.ok(jc(JobCommand{CompleteAction: &CompleteJobAction{JobOwner: owner, Sequence: 1, Status: EffectSucceeded, Result: []byte("reply")}}))
	completed := observeAt(t, h.db, "r", h.index, h.index)
	require.Equal(t, authorized.Step, completed.Step)
	require.Equal(t, EffectSucceeded, completed.PendingAction.Status)
	h.ok(dependencyChange("r", djob.JobControlChange{Pause: true}))
	requested := observeAt(t, h.db, "r", h.index, h.index)
	require.True(t, requested.Control.PauseRequested)
	require.EqualValues(t, 1, requested.Control.Revision)
	h.ok(jc(JobCommand{Park: &ParkJob{JobOwner: owner, ExpectedStep: completed.Step}}))
	paused := observeAt(t, h.db, "r", h.index, h.index)
	require.Equal(t, JobPaused, paused.Status)
	h.ok(jc(JobCommand{Signal: &SignalJob{TenantID: "t", RunID: "r", EventID: "one", Key: "k"}}))
	require.Equal(t, paused, observeAt(t, h.db, "r", h.index, h.index), "a signal is observable even when the paused summary is unchanged")
}

func TestJobObservationIndirectWritesAndPurge(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	lifePolicy(h, "t", djob.DefaultJobLifecyclePolicy())
	h.launch("t", "job", "parent")
	h.launch("t", "job", "child")
	h.ok(dependOn("parent", "child"))
	parent := observeAt(t, h.db, "parent", h.index, h.index)
	require.Equal(t, JobWaiting, parent.Status)
	observeAt(t, h.db, "child", h.index, h.index)
	owner := h.claimJob("t", "child", "a")
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobComplete, Status: JobSucceeded, Quiescent: true}}))
	completed := h.index
	parent = observeAt(t, h.db, "parent", completed, completed)
	require.Equal(t, JobReady, parent.Status)
	child := observeAt(t, h.db, "child", completed, completed)
	h.ok(jc(purge("t", "child", child.Step, h.at, 1)))
	_, applied, revision, err := h.db.ObserveJob("t", "child")
	var rejection *CommandRejection
	require.ErrorAs(t, err, &rejection)
	require.Equal(t, "not_found", rejection.Code)
	require.Equal(t, h.index, applied)
	require.Zero(t, revision)
	require.NoError(t, h.db.db.View(func(tx *bbolt.Tx) error {
		require.Nil(t, tx.Bucket(jobCountersBucket).Get(observationCounterKey(jobKey("t", "child"))))
		return nil
	}))
	require.Equal(t, parent, observeAt(t, h.db, "parent", h.index, completed))
	// The idle parent expires with no worker or client attached.
	p := dependencyView(t, h, "parent").Run
	h.at = p.Lifecycle.Deadline
	h.ok(lifeExpiry(p))
	expired := observeAt(t, h.db, "parent", h.index, h.index)
	require.Equal(t, JobCancelled, expired.Status)
	require.NotEmpty(t, expired.Lifecycle.ExpiryCause)
}

func TestJobObservationExpiryOnRenewal(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	policy := djob.DefaultJobLifecyclePolicy()
	policy.MaxHistoryBytes = 32 << 10
	lifePolicy(h, "t", policy)
	h.launch("t", "job", "r")
	owner := h.claimJob("t", "r", "first")
	h.ok(jc(JobCommand{Renew: &RenewJob{JobOwner: owner, LeaseUntil: h.at.Add(2 * time.Minute)}}))
	v := observeAt(t, h.db, "r", h.index, h.index)
	require.Equal(t, "history", v.Lifecycle.ExpiryCause)
}

func TestJobObservationScheduledBatchAndQuotaIsolation(t *testing.T) {
	h := newChannelHarness(t)
	d := h.trigger("t", "batch", 2).JobTriggerDefinition
	d.Timing.MissedPolicy, d.Timing.CatchUpLimit = MissedReplay, 2
	trigger := h.ok(jc(JobCommand{PutTrigger: &PutJobTrigger{Definition: d, ExpectedRevision: 1, NextAt: h.at.Add(time.Second)}})).Job.Trigger
	lifePolicy(h, "t", djob.DefaultJobLifecyclePolicy())
	h.at = h.at.Add(2 * time.Second)
	plan := jc(triggerPlan(t, *trigger, h.at))
	plan.JobObservedAt = h.at
	require.Equal(t, 2, h.ok(plan).Job.Created)
	created := h.index
	var ids []string
	for _, at := range plan.Job.Materialize.Plan.Occurrences {
		id := JobOccurrenceRunID("t", "batch", plan.Job.Materialize.Plan.Revision, at)
		ids = append(ids, id)
		observeAt(t, h.db, id, created, created)
	}
	require.Len(t, ids, 2)
	h.claimJob("t", ids[0], "one")
	observeAt(t, h.db, ids[0], h.index, h.index)
	observeAt(t, h.db, ids[1], h.index, created)
	require.NoError(t, h.db.db.View(func(tx *bbolt.Tx) error {
		b := tx.Bucket(jobCountersBucket)
		for _, k := range []string{jobKey("tenant", "t"), jobKey("group", "t", "group")} {
			require.Equal(t, binary.BigEndian.AppendUint64(nil, 1), b.Get([]byte(k)))
		}
		return nil
	}))
}

func TestJobObservationRejectsInvalidMetadata(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	lifePolicy(h, "t", djob.DefaultJobLifecyclePolicy())
	h.launch("t", "job", "r")
	require.NoError(t, h.db.db.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket(jobCountersBucket).Put(observationCounterKey(jobKey("t", "r")), binary.BigEndian.AppendUint64(nil, h.index+1))
	}))
	_, _, _, err := h.db.ObserveJob("t", "r")
	require.ErrorContains(t, err, "inconsistent job observation index")
	require.NoError(t, h.db.db.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket(metadataBucket).Delete(jobObservationStartKey)
	}))
	var b bytes.Buffer
	require.NoError(t, h.db.Snapshot(&b))
	dest, cleanup := NewTestDB(t)
	defer cleanup()
	require.ErrorContains(t, dest.RestoreAt(&b, h.index), "job observation baseline")
	require.Zero(t, dest.LastAppliedIndex())
}
