package db

import (
	"testing"
	"time"

	"github.com/duravela/djob/pkg/commit"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/stretchr/testify/require"
	"go.etcd.io/bbolt"
)

// A writer with a fast clock should not make a released bus claimable again.
// The worker's separate check before executing a handler is already too late
// to prevent a reservation and a new attempt.
func TestCoordinationResumeUsesObservedWakeTime(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "group", "job", "driver", "bus")
	lifePolicy(h, "t", djob.DefaultJobLifecyclePolicy())
	h.launch("t", "job", "r")
	owner := h.claimJob("t", "r", "first")
	due := h.at.Add(10 * time.Second)
	h.ok(jc(JobCommand{Advance: &AdvanceJob{
		JobOwner: owner, Kind: JobWait, ReleaseOnWait: true, Quiescent: true, WakeAt: due,
	}}))
	h.ok(interactiveChange("writer", djob.JobControlChange{Pause: true}))

	h.at = h.at.Add(8 * time.Second)
	req := interactiveChange("writer", djob.JobControlChange{Resume: true, ExpectedRevision: 1})
	req.At, req.JobObservedAt = due, h.at
	resumed := h.ok(req).Job.Run
	require.Equal(t, due, resumed.WakeAt)
	claim := jc(JobCommand{Claim: &ClaimJob{
		JobOwner:   JobOwner{TenantID: "t", RunID: "r", AttemptID: "second", OwnerID: "worker"},
		LeaseUntil: h.at.Add(time.Minute),
	}})
	claim.JobObservedAt = h.at
	result := h.apply(claim)
	bus, err := h.db.GetJobResource("bus")
	require.NoError(t, err)
	t.Logf("observed=%s due=%s status=%s bus=%s owner=%q", h.at, due, resumed.Status, bus.State, bus.OwnerID)
	require.Equal(t, JobWaiting, resumed.Status)
	require.Equal(t, ResourceAvailable, bus.State)
	require.NotNil(t, result.Rejection)
	require.Equal(t, "not_ready", result.Rejection.Code)
	h.at = due
	h.ok(jc(JobCommand{Wake: &WakeJob{TenantID: "t", RunID: "r", WakeAt: due}}))
	h.claimJob("t", "r", "on-time")
}

// A queued resume request can arrive after the lease has expired even if its
// authenticated author created it while the lease was valid.
func TestCoordinationResumeRejectsExpiredHeldLease(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "group", "job", "driver", "bus")
	lifePolicy(h, "t", djob.DefaultJobLifecyclePolicy())
	h.launch("t", "job", "r")
	owner := h.claimJob("t", "r", "first")
	h.ok(interactiveChange("writer", djob.JobControlChange{Pause: true}))
	parked := h.ok(jc(JobCommand{Park: &ParkJob{JobOwner: owner, ExpectedStep: 0}})).Job.Run
	require.NotEmpty(t, parked.OwnerID)
	req := interactiveChange("writer", djob.JobControlChange{Resume: true, ExpectedRevision: 1})
	req.At = parked.LeaseUntil.Add(-time.Second)
	req.JobObservedAt = parked.LeaseUntil.Add(time.Second)
	result := h.apply(req)
	if result.Rejection == nil {
		t.Fatalf("resume accepted as %s, lease expired %s, observed at %s", result.Job.Run.Status, parked.LeaseUntil, req.JobObservedAt)
	}
	require.Equal(t, "lease_expired", result.Rejection.Code)
	run, err := h.db.GetJobRun("t", "r")
	require.NoError(t, err)
	require.Equal(t, JobPaused, run.Status)
	require.Equal(t, parked.Control.Revision, run.Control.Revision)
}

// The two runs have independent grants. The prerequisite did not request
// either reverse-edge write. Keep enough history for its first live claim.
func TestCoordinationIndependentPrerequisiteSurvivesParentCancellation(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	p := djob.DefaultJobLifecyclePolicy()
	p.MaxHistoryBytes = (25 << 10) + 1
	lifePolicy(h, "t", p)
	h.launch("t", "job", "parent")
	child := h.ok(jc(JobCommand{Control: &ControlJob{
		TenantID: "t", RunID: "child", Actor: "Alice",
		Change: djob.JobControlChange{Launch: &djob.ControlledLaunch{DefinitionID: "job", DefinitionRevision: 1}},
	}})).Job.Run
	parent := h.ok(dependOn("parent", "child")).Job.Run
	require.EqualValues(t, 25<<10, parent.Lifecycle.HistoryBytes)
	inspect := func(label string) *JobRun {
		t.Helper()
		run, err := h.db.GetJobRun("t", "child")
		require.NoError(t, err)
		t.Logf("%s controller=%q status=%s bytes=%d elapsed=%t cause=%s", label, run.Control.Controller, run.Status, run.Lifecycle.HistoryBytes, run.Lifecycle.Elapsed, run.Lifecycle.ExpiryCause)
		return run
	}
	require.Equal(t, child.Lifecycle, inspect("linked").Lifecycle)
	restoreDependencyState(t, h)
	h.ok(jc(JobCommand{Cancel: &CancelJob{TenantID: "t", RunID: "parent", Reason: "parent decided to stop"}}))
	after := inspect("detached")
	require.Empty(t, after.Dependents)
	require.Equal(t, child.Lifecycle, after.Lifecycle)
	cancelled, err := h.db.GetJobRun("t", "parent")
	require.NoError(t, err)
	require.Equal(t, JobCancelled, cancelled.Status)
	require.EqualValues(t, 34<<10+len(cancelled.CancelReason), cancelled.Lifecycle.HistoryBytes)
	require.EqualValues(t, 50<<10+len(cancelled.CancelReason), lifeUsage(h).HistoryBytes)
	h.claimJob("t", "child", "first")
}

// A new request envelope can represent the same already-accepted occurrence.
// Preserve the public acknowledgement without making the first claim impossible.
func TestCoordinationActivationRedeliveryPreservesFirstClaim(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "work", "")
	h.eventTrigger("t", "ingest", "meters", 1)
	policy := djob.DefaultJobLifecyclePolicy()
	policy.MaxHistoryBytes = 32 << 10
	lifePolicy(h, "t", policy)
	req := jc(activation("t", "ingest", "meters", "e1", h.at))
	req.At, req.JobObservedAt, req.RequestID = h.at, h.at, "original"
	accepted := h.ok(req)
	id := accepted.Job.Activation.RunID
	lookup := func() *JobRun {
		t.Helper()
		run, err := h.db.GetJobRun("t", id)
		require.NoError(t, err)
		return run
	}
	before := lookup()
	require.False(t, before.Lifecycle.Elapsed)
	require.Equal(t, accepted, h.ok(req))
	require.Equal(t, before.Lifecycle.HistoryBytes, lookup().Lifecycle.HistoryBytes)
	req.RequestID = "redelivery"
	seen := h.ok(req)
	require.Equal(t, id, seen.Job.Activation.RunID)
	require.Equal(t, seen, h.ok(req))
	after := lookup()
	t.Logf("before=%d after=%d elapsed=%t cause=%s", before.Lifecycle.HistoryBytes, after.Lifecycle.HistoryBytes, after.Lifecycle.Elapsed, after.Lifecycle.ExpiryCause)
	require.Equal(t, before.Lifecycle, after.Lifecycle)
	require.Empty(t, seen.Job.Activation.Data)
	restoreDependencyState(t, h)
	require.Equal(t, seen, h.ok(req))
	conflict := *req.Job.Activate
	conflict.Data = []byte("different")
	h.reject(jc(JobCommand{Activate: &conflict}), "activation_conflict")
	h.claimJob("t", id, "first")
}

// A v29 response is immutable, even when it came from an early resume.
// A current claim is a separate decision and must check the actual wake condition.
func TestCoordinationUpgradeRechecksReadyTimer(t *testing.T) {
	for _, mode := range []string{"timer", "event"} {
		t.Run(mode, func(t *testing.T) {
			h := newChannelHarness(t)
			h.job("t", "group", "job", "driver", "bus")
			h.launch("t", "job", "r")
			owner := h.claimJob("t", "r", "first")
			due := h.at.Add(time.Minute)
			h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobWait, ReleaseOnWait: true, Quiescent: true, WaitKey: "result", WakeAt: due}}))
			h.ok(interactiveChange("writer", djob.JobControlChange{Pause: true}))
			resume := interactiveChange("writer", djob.JobControlChange{Resume: true, ExpectedRevision: 1})
			resume.At, resume.JobObservedAt, resume.RequestID = due, h.at, "old-resume"
			h.index++
			result := h.db.ApplyEntries([]commit.Entry{logEntry(t, h.index, Command{Type: CmdState, Version: JobRecoveryCommandVersion, State: &resume})})
			require.NoError(t, result.Error)
			require.Len(t, result.StateResults, 1)
			legacy := result.StateResults[0]
			require.NoError(t, legacy.Err())
			require.Equal(t, JobReady, legacy.Job.Run.Status)
			format := func(expected byte) {
				t.Helper()
				require.NoError(t, h.db.db.View(func(tx *bbolt.Tx) error {
					require.Equal(t, []byte{expected}, tx.Bucket(metadataBucket).Get(formatKey))
					return nil
				}))
			}
			format(22)
			restoreDependencyState(t, h)
			claim := jc(JobCommand{Claim: &ClaimJob{JobOwner: JobOwner{TenantID: "t", RunID: "r", AttemptID: "second", OwnerID: "w"}, LeaseUntil: due.Add(time.Minute)}})
			claim.RequestID, claim.At, claim.JobObservedAt = "early", due, h.at
			refusal := h.reject(claim, "not_ready")
			format(24)
			require.Equal(t, legacy, h.ok(resume))
			bus, err := h.db.GetJobResource("bus")
			require.NoError(t, err)
			require.Equal(t, ResourceAvailable, bus.State)
			if mode == "event" {
				h.ok(jc(JobCommand{Signal: &SignalJob{TenantID: "t", RunID: "r", EventID: "done", Key: "result"}}))
			} else {
				h.at = due
			}
			claim.JobObservedAt = h.at
			require.Equal(t, refusal, h.reject(claim, "not_ready"))
			h.claimJob("t", "r", "on-time")
			if mode == "event" {
				require.Equal(t, "done", dependencyView(t, h, "r").Event.ID)
			}
		})
	}
}

func TestCoordinationDuplicateSignalBudget(t *testing.T) {
	for _, mode := range []string{"exact", "headroom", "tenant", "paused", "timer"} {
		t.Run(mode, func(t *testing.T) {
			h := newChannelHarness(t)
			h.job("t", "", "job", "")
			sig := jc(JobCommand{Signal: &SignalJob{TenantID: "t", RunID: "r", Key: "signal", EventID: "e", Data: []byte("original")}})
			sig.At, sig.RequestID = h.at, "signal"
			// A full event receipt includes a run, an inbox record and both
			// payload copies. Budget for launch, two deliveries and one claim.
			const full = uint64(9<<10 + 2*(len("signal")+len("original")))
			limit := 24<<10 + 2*full
			switch mode {
			case "paused":
				limit += 16 << 10 // pause and resume
			case "timer":
				limit += 24 << 10 // initial claim, wait and wake
			case "headroom":
				limit++
			}
			p := djob.DefaultJobLifecyclePolicy()
			if mode == "tenant" {
				p.MaxTenantHistoryBytes = limit - 1
			} else {
				p.MaxHistoryBytes = limit
			}
			lifePolicy(h, "t", p)
			h.launch("t", "job", "r")
			switch mode {
			case "paused":
				h.ok(interactiveChange("writer", djob.JobControlChange{Pause: true}))
			case "timer":
				owner := h.claimJob("t", "r", "first")
				h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobWait, WakeAt: h.at.Add(time.Second)}}))
			}
			delivered := h.ok(sig)
			used := lifeUsage(h)
			sig.RequestID = "same-event-new-request"
			ack := h.ok(sig)
			require.Equal(t, delivered.Job.Event.ID, ack.Job.Event.ID)
			if mode == "headroom" {
				require.Equal(t, delivered.Job.Event, ack.Job.Event)
				require.Equal(t, used.HistoryBytes+full, lifeUsage(h).HistoryBytes)
			} else {
				require.Empty(t, ack.Job.Event.Data)
				require.Equal(t, used, lifeUsage(h))
			}
			restoreDependencyState(t, h)
			require.Equal(t, ack, h.ok(sig))
			changed := *sig.Job.Signal
			changed.Key = "different"
			h.reject(jc(JobCommand{Signal: &changed}), "event_conflict")
			switch mode {
			case "paused":
				h.ok(interactiveChange("writer", djob.JobControlChange{Resume: true, ExpectedRevision: 1}))
			case "timer":
				h.at = h.at.Add(time.Second)
				h.ok(jc(JobCommand{Wake: &WakeJob{TenantID: "t", RunID: "r", WakeAt: h.at}}))
			}
			h.claimJob("t", "r", "new")
		})
	}
}
