package db

import (
	"testing"
	"time"

	"github.com/duravela/djob/pkg/commit"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/stretchr/testify/require"
	"go.etcd.io/bbolt"
)

func interactiveChange(actor string, v djob.JobControlChange) StateCommand {
	return jc(JobCommand{Control: &ControlJob{TenantID: "t", RunID: "r", Actor: actor, Change: v}})
}

func TestInteractivePausePersistsWaitAndInbox(t *testing.T) {
	for _, mode := range []string{"event", "future", "due"} {
		t.Run(mode, func(t *testing.T) {
			h := newChannelHarness(t)
			h.job("t", "", "job", "")
			h.launch("t", "job", "r")
			owner := h.claimJob("t", "r", "a1")
			due := h.at.Add(time.Hour)
			h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobWait, State: []byte("saved"), WaitKey: "answer", WakeAt: due}}))
			pause := interactiveChange("writer", djob.JobControlChange{Pause: true})
			pause.RequestID = "pause"
			paused := h.ok(pause)
			require.Equal(t, JobPaused, paused.Job.Run.Status)
			require.Equal(t, uint64(1), paused.Job.Run.Control.Revision)
			require.Equal(t, uint64(1), h.usage("t").PendingRuns)
			require.Error(t, h.db.ValidateRecoveryRelease())
			h.reject(jc(JobCommand{Claim: &ClaimJob{JobOwner: owner, LeaseUntil: due}}), "not_ready")
			h.reject(interactiveChange("writer", djob.JobControlChange{Resume: true}), "revision_conflict")
			timers, err := h.db.ListDueJobTimers(due, nil, 10)
			require.NoError(t, err)
			require.Empty(t, timers.Runs)
			if mode == "event" {
				event := h.ok(jc(JobCommand{Signal: &SignalJob{TenantID: "t", RunID: "r", EventID: "x", Key: "answer", Data: []byte("yes")}}))
				require.Equal(t, JobPaused, event.Job.Run.Status)
			}
			restoreDependencyState(t, h)
			require.Equal(t, paused, h.ok(pause))
			if mode == "due" {
				h.at = due
				h.reject(jc(JobCommand{Wake: &WakeJob{TenantID: "t", RunID: "r", WakeAt: due}}), "not_due")
			}
			resumed := h.ok(interactiveChange("writer", djob.JobControlChange{Resume: true, ExpectedRevision: 1})).Job.Run
			require.Equal(t, uint64(1), resumed.Step)
			require.Equal(t, uint64(2), resumed.Control.Revision)
			require.Equal(t, due, resumed.WakeAt)
			require.Equal(t, []byte("saved"), resumed.State)
			if mode == "future" {
				require.Equal(t, JobWaiting, resumed.Status)
				timers, err = h.db.ListDueJobTimers(due, nil, 10)
				require.NoError(t, err)
				require.Len(t, timers.Runs, 1)
				return
			}
			require.Equal(t, JobReady, resumed.Status)
			next := h.claimJob("t", "r", "a2")
			complete := &AdvanceJob{JobOwner: next, ExpectedStep: 1, Kind: JobComplete, Status: JobSucceeded, Quiescent: true}
			if mode == "event" {
				h.reject(jc(JobCommand{Advance: complete}), "not_ready")
				complete.EventID = "x"
			}
			h.ok(jc(JobCommand{Advance: complete}))
			require.NoError(t, h.db.ValidateRecoveryRelease())
		})
	}
}

func TestInteractivePauseFencesActionsNotAuthorizedResults(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "batch", "job", "binding", "bus")
	h.launch("t", "job", "r")
	owner := h.claimJob("t", "r", "first")
	next := &AdvanceJob{JobOwner: owner, Kind: JobDoAction, Operation: "select"}
	h.ok(jc(JobCommand{Advance: next}))
	result := jc(JobCommand{CompleteAction: &CompleteJobAction{JobOwner: owner, Sequence: 1, Status: EffectSucceeded, Result: []byte("ok")}})
	result.At = h.at
	h.at = h.at.Add(time.Second)
	run := h.ok(interactiveChange("a", djob.JobControlChange{Pause: true})).Job.Run
	require.True(t, run.Control.PauseRequested)
	require.Equal(t, JobRunning, run.Status)
	park := jc(JobCommand{Park: &ParkJob{JobOwner: owner, ExpectedStep: 1}})
	h.reject(park, "effect_uncertain")
	h.reject(interactiveChange("a", djob.JobControlChange{Resume: true, ExpectedRevision: 1}), "not_ready")
	h.ok(result)
	next.ExpectedStep = 1
	h.reject(jc(JobCommand{Advance: next}), "pause_requested")
	parked := h.ok(park).Job.Run
	require.Equal(t, JobPaused, parked.Status)
	require.Equal(t, owner.AttemptID, parked.AttemptID)
	require.Equal(t, []byte("ok"), parked.PendingAction.Result)
	h.reject(jc(JobCommand{Advance: next}), "pause_requested")
	h.reject(interactiveChange("a", djob.JobControlChange{ExpectedRevision: 1, Phase: &djob.JobPhase{Name: "other"}}), "not_ready")
	until := h.at.Add(time.Minute)
	h.ok(jc(JobCommand{Renew: &RenewJob{JobOwner: owner, LeaseUntil: until}}))
	restoreDependencyState(t, h)
	h.at = until
	h.reject(interactiveChange("a", djob.JobControlChange{Resume: true, ExpectedRevision: 1}), "lease_expired")
	expired := h.ok(jc(JobCommand{Expire: &ExpireJob{JobOwner: owner, LeaseUntil: until}})).Job.Run
	require.Equal(t, JobUnknown, expired.Status)
	resource, err := h.db.GetJobResource("bus")
	require.NoError(t, err)
	require.Equal(t, ResourceBlocked, resource.State)
	h.reject(jc(JobCommand{Advance: next}), "stale_owner")
	h.reject(interactiveChange("a", djob.JobControlChange{Resume: true, ExpectedRevision: 1}), "not_ready")
}

func TestInteractivePhasePreservesPinnedConstraintsAndRechecksGrants(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "g", "job", "binding", "group")
	for _, id := range []string{"binding", "definition", "extra"} {
		h.ok(jc(JobCommand{PutResource: &PutJobResource{Spec: ResourceSpec{ID: id, Duplex: "none", Capacity: 1}}}))
		h.ok(jc(JobCommand{Grant: &PutResourceGrant{Grant: ResourceGrant{TenantID: "t", ResourceID: id, Allowed: true}}}))
	}
	h.ok(jc(JobCommand{PutBinding: &PutJobBinding{ExpectedRevision: 1, Binding: JobBinding{TenantID: "t", ID: "binding", Driver: "driver", DriverVersion: "1", Resources: []string{"binding"}}}}))
	h.ok(jc(JobCommand{PutDefinition: &PutJobDefinition{ExpectedRevision: 1, Definition: JobDefinition{TenantID: "t", ID: "job", Runtime: StepRuntime, GroupID: "g", BindingID: "binding", Handler: "h", HandlerVersion: "1", Resources: []string{"definition"}}}}))
	launch := interactiveChange("a", djob.JobControlChange{Launch: &djob.ControlledLaunch{DefinitionID: "job", DefinitionRevision: 2, Paused: true}})
	h.ok(launch)
	ready, err := h.db.ListReadyJobs("t", nil, 10)
	require.NoError(t, err)
	require.Empty(t, ready.Runs)
	phase := func(rev uint64, ids ...string) StateCommand {
		return interactiveChange("a", djob.JobControlChange{ExpectedRevision: rev, Phase: &djob.JobPhase{Name: "publish", Resources: ids}})
	}
	h.reject(phase(1, "extra", "extra"), "invalid")
	h.reject(phase(1, "missing"), "not_found")
	run := h.ok(phase(1, "extra", "binding")).Job.Run
	require.Equal(t, []string{"binding", "definition", "extra", "group"}, run.Resources)
	h.ok(jc(JobCommand{Grant: &PutResourceGrant{ExpectedRevision: 1, Grant: ResourceGrant{TenantID: "t", ResourceID: "extra"}}}))
	h.ok(interactiveChange("a", djob.JobControlChange{ExpectedRevision: 2, Resume: true}))
	h.reject(jc(JobCommand{Claim: &ClaimJob{JobOwner: JobOwner{TenantID: "t", RunID: "r", OwnerID: "w", AttemptID: "a"}, LeaseUntil: h.at.Add(time.Minute)}}), "resource_denied")
	h.ok(interactiveChange("a", djob.JobControlChange{ExpectedRevision: 3, Pause: true}))
	require.Equal(t, []string{"binding", "definition", "group"}, h.ok(phase(4)).Job.Run.Resources)
	h.ok(interactiveChange("a", djob.JobControlChange{ExpectedRevision: 5, Resume: true}))
	owner := h.claimJob("t", "r", "a")
	h.reject(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobWait, ReleaseOnWait: true, WaitKey: "done"}}), "not_quiescent")
	for _, id := range run.Resources {
		res, err := h.db.GetJobResource(id)
		require.NoError(t, err)
		if id == "extra" {
			require.Equal(t, ResourceAvailable, res.State)
		} else {
			require.Equal(t, ResourceOwned, res.State)
		}
	}
}

func TestInteractiveVersionAdmissionAndSnapshot(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	h.launch("t", "job", "r")
	cmd := interactiveChange("writer", djob.JobControlChange{Pause: true})
	cmd.At, cmd.RequestID = h.at, "pause"
	require.Equal(t, uint32(27), cmd.CommandVersion())
	require.False(t, cmd.NeedsAdmission())
	for _, change := range []djob.JobControlChange{{Resume: true}, {Launch: &djob.ControlledLaunch{}}, {Dependency: &djob.DependencyRequest{}}, {Phase: &djob.JobPhase{}}} {
		require.True(t, interactiveChange("writer", change).NeedsAdmission())
	}
	require.Equal(t, JobCommandVersion, jc(JobCommand{Advance: &AdvanceJob{Kind: JobWait}}).CommandVersion())
	require.Equal(t, InteractiveJobCommandVersion, jc(JobCommand{Advance: &AdvanceJob{Kind: JobWait, ReleaseOnWait: true}}).CommandVersion())
	result := h.db.ApplyEntries([]commit.Entry{logEntry(t, h.index+1, Command{Type: CmdState, Version: 26, State: &cmd})})
	require.ErrorContains(t, result.Error, "requires version 27")
	require.Equal(t, h.index, h.db.LastAppliedIndex())
	h.reject(interactiveChange("writer", djob.JobControlChange{Pause: true, Resume: true}), "invalid")
	require.NoError(t, h.db.db.View(func(tx *bbolt.Tx) error {
		require.Equal(t, []byte{20}, tx.Bucket(metadataBucket).Get(formatKey))
		require.NotNil(t, tx.Bucket(oidcLogoutBucket))
		return nil
	}))
	h.ok(cmd)
	restoreDependencyState(t, h)
	require.Equal(t, JobPaused, h.ok(cmd).Job.Run.Status)
}

func TestInteractiveReleaseWaitSkipsOnlyConsumedEventAndKeepsLegacyDecisionInvalid(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "group", "job", "", "bus")
	h.launch("t", "job", "r")
	owner := h.claimJob("t", "r", "first")
	// Pre-upgrade handlers could submit arbitrary decision strings. Replaying a
	// literal "wait-release" under v8 must produce the old rejection.
	old := jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobWaitRelease, WaitKey: "again", Quiescent: true}})
	require.Equal(t, JobCommandVersion, old.CommandVersion())
	h.reject(old, "invalid")
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobWait, WaitKey: "again"}}))
	signal := func(id string) {
		h.ok(jc(JobCommand{Signal: &SignalJob{TenantID: "t", RunID: "r", Key: "again", EventID: id}}))
	}
	signal("one")
	again := &AdvanceJob{JobOwner: owner, ExpectedStep: 1, Kind: JobWait, ReleaseOnWait: true, Quiescent: true, WaitKey: "again", EventID: "one"}
	r := h.ok(jc(JobCommand{Advance: again})).Job.Run
	require.Equal(t, JobWaiting, r.Status)
	require.Empty(t, r.OwnerID)
	signal("two")
	signal("xyz")
	again.JobOwner = h.claimJob("t", "r", "second")
	again.ExpectedStep, again.EventID = 2, "two"
	r = h.ok(jc(JobCommand{Advance: again})).Job.Run
	require.Equal(t, JobReady, r.Status)
	v, err := h.db.GetJobView("t", "r")
	require.NoError(t, err)
	require.Equal(t, "xyz", v.Event.ID)
}
