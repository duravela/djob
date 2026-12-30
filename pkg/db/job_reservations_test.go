package db

import (
	"context"
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/commit"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/duravela/djob/sdk/go/handlers"
	"github.com/stretchr/testify/require"
	"go.etcd.io/bbolt"
)

const pendingReport = `{"id":"export-1","status":"pending"}`

// A mixed set exercises both the singleton's flat encoding and the pool's
// independent, per-epoch allocations. The tenant has no spare held capacity.
func reservationFixture(t *testing.T, controlled bool, attempts uint64) (*channelHarness, JobOwner) {
	t.Helper()
	h := newChannelHarness(t)
	h.ok(poolSpec("singleton", 1, 0))
	h.ok(poolSpec("pool", 2, 0))
	h.job("t", "group", "dummy", "driver", "singleton", "pool")
	p := djob.DefaultJobLifecyclePolicy()
	p.MaxHeldResources, p.MaxRunning, p.MaxAttempts = 2, 1, attempts
	lifePolicy(h, "t", p)
	input, err := json.Marshal(handlers.OperationInput{
		Timeout: time.Hour, PollInterval: 10 * time.Second, ReserveOnWait: true, AllowCancelSignal: true,
	})
	require.NoError(t, err)
	put := jc(JobCommand{PutDefinition: &PutJobDefinition{Definition: JobDefinition{
		TenantID: "t", ID: "op", Runtime: StepRuntime, GroupID: "group", Handler: "operation", HandlerVersion: "1", BindingID: "driver", Input: input,
	}}})
	require.Equal(t, JobReservationCommandVersion, put.CommandVersion())
	require.True(t, h.ok(put).Job.Definition.ReservationProfile)
	if controlled {
		h.ok(interactiveChange("writer", djob.JobControlChange{Launch: &djob.ControlledLaunch{DefinitionID: "op", DefinitionRevision: 1}}))
	} else {
		h.launch("t", "op", "r")
	}
	return h, h.claimJob("t", "r", "first")
}

func reservationSubmit(h *channelHarness, owner JobOwner, report string) {
	h.t.Helper()
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobDoAction, Operation: "submit"}}))
	h.ok(jc(JobCommand{CompleteAction: &CompleteJobAction{JobOwner: owner, Sequence: 1, Status: EffectSucceeded, Result: []byte(report)}}))
}

func reservationWait(h *channelHarness, owner JobOwner, step uint64) StateCommand {
	h.t.Helper()
	run, err := h.db.GetJobRun("t", "r")
	require.NoError(h.t, err)
	state, err := json.Marshal(handlers.OperationState{ID: "export-1", Phase: "wait", Deadline: run.CreatedAt.Add(time.Hour)})
	require.NoError(h.t, err)
	return jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, ExpectedStep: step, Kind: JobWait, ReserveOnWait: true, Quiescent: true,
		WaitKey: handlers.OperationKey("export-1"), WakeAt: h.at.Add(10 * time.Second), State: state}})
}

func reservationAction(owner JobOwner, step uint64, operation, event string) StateCommand {
	return jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, ExpectedStep: step, Kind: JobDoAction,
		Operation: operation, EventID: event, Input: []byte(`{"id":"export-1"}`)}})
}

func TestReservationReattachThroughPauseCallbackAndFailover(t *testing.T) {
	h, first := reservationFixture(t, true, 10)
	start := h.at
	reservationSubmit(h, first, pendingReport)
	require.EqualValues(t, 1, lifeUsage(h).Running)
	wait := reservationWait(h, first, 1)
	wait.RequestID, wait.At = "detach", h.at
	require.Equal(t, JobReservationCommandVersion, wait.CommandVersion())
	accepted := h.ok(wait)
	run := accepted.Job.Run
	require.Equal(t, JobWaiting, run.Status)
	require.Empty(t, run.OwnerID)
	require.Empty(t, run.AttemptID)
	require.True(t, run.LeaseUntil.IsZero())
	require.Equal(t, first.AttemptID, run.LastAttemptID)
	require.Equal(t, []uint64{1, 1}, run.Reservation.Epochs)
	require.Equal(t, "export-1", run.Reservation.OperationID)
	require.Equal(t, start, run.Lifecycle.HeldAt)
	require.EqualValues(t, 2, lifeUsage(h).HeldResources)
	require.Zero(t, lifeUsage(h).Running)
	require.Error(t, h.db.ValidateRecoveryRelease())
	stats, err := h.db.StateInventory(context.Background(), 8)
	require.NoError(t, err)
	require.EqualValues(t, 2, stats.Kinds[InventoryResources].Counts[InventoryOwned])
	for _, id := range run.Resources {
		resource := poolRead(h, id)
		require.Len(t, resource.Reservations(), 1)
		slot := resource.Reservations()[0]
		require.Equal(t, ResourceReserved, slot.State)
		require.Empty(t, slot.OwnerID)
		require.True(t, slot.LeaseUntil.IsZero())
		require.Equal(t, first.AttemptID, slot.AttemptID)
		h.reject(poolClear(id, 1), "stale_owner")
		h.reject(poolSpec(id, 3, 1), "resource_busy")
	}
	h.reject(jc(JobCommand{Renew: &RenewJob{JobOwner: first, LeaseUntil: h.at.Add(time.Hour)}}), "stale_owner")
	h.reject(jc(JobCommand{Expire: &ExpireJob{JobOwner: first, LeaseUntil: h.at.Add(time.Minute)}}), "stale_owner")
	h.ok(callbackGrant(1))
	h.ok(interactiveChange("writer", djob.JobControlChange{ExpectedRevision: 2, Pause: true}))
	h.reject(interactiveChange("writer", djob.JobControlChange{ExpectedRevision: 3, Phase: &djob.JobPhase{Name: "other"}}), "not_ready")
	h.reject(interactiveChange("writer", djob.JobControlChange{ExpectedRevision: 3, Dependency: &djob.DependencyRequest{RunID: "child"}}), "not_ready")
	h.at = h.at.Add(3 * time.Second)
	h.job("peer", "group", "peer", "driver", "pool")
	h.launch("peer", "peer", "r")
	h.claimJob("peer", "r", "first")
	peer := poolRead(h, "pool").Allocations[1]
	require.EqualValues(t, 2, peer.Epoch)
	for _, id := range run.Resources {
		h.ok(poolHold(id, 1, true))
	}
	hint := h.ok(callbackHint(2, "e"))
	require.Equal(t, JobPaused, hint.Job.Run.Status)
	restoreDependencyState(t, h)
	require.Equal(t, accepted, h.ok(wait))
	require.Equal(t, JobReady, h.ok(interactiveChange("writer", djob.JobControlChange{ExpectedRevision: 3, Resume: true})).Job.Run.Status)
	grant := func(revision uint64, allow bool) {
		h.ok(jc(JobCommand{Grant: &PutResourceGrant{ExpectedRevision: revision, Grant: ResourceGrant{TenantID: "t", ResourceID: "singleton", Allowed: allow}}}))
	}
	grant(1, false)
	h.reject(poolClaim(h, "t", "r"), "resource_denied")
	ready, err := h.db.ListDispatchJobs(nil, 8, nil)
	require.NoError(t, err)
	require.Empty(t, ready.Entries)
	grant(2, true)
	ready, err = h.db.ListDispatchJobs(nil, 8, nil)
	require.NoError(t, err)
	require.Len(t, ready.Entries, 1)
	diagnostic := h.diagnostic("t", "r")
	for _, resource := range diagnostic.Resources {
		require.True(t, resource.Reserved)
		require.False(t, resource.Held)
	}
	require.NotContains(t, diagnostic.Gates, "resource_busy")
	require.NotContains(t, diagnostic.Gates, "resource_maintenance")
	stale := poolClaim(h, "t", "r")
	stale.Job.Claim.AttemptID = first.AttemptID
	h.reject(stale, "stale_attempt")
	next := h.claimJob("t", "r", "second")
	require.EqualValues(t, 1, lifeUsage(h).Running)
	require.EqualValues(t, 2, lifeUsage(h).HeldResources)
	require.EqualValues(t, 2, poolRead(h, "pool").Epoch)
	require.EqualValues(t, 1, poolRead(h, "singleton").Epoch)
	require.Equal(t, next.AttemptID, poolRead(h, "singleton").AttemptID)
	require.Equal(t, peer, poolRead(h, "pool").Allocations[1])
	h.reject(reservationAction(first, 2, "reconcile", hint.Job.Event.ID), "stale_owner")
	h.reject(reservationAction(next, 2, "submit", hint.Job.Event.ID), "invalid")
	other := reservationAction(next, 2, "reconcile", hint.Job.Event.ID)
	other.Job.Advance.Input = []byte(`{"id":"other"}`)
	h.reject(other, "invalid")
	h.ok(reservationAction(next, 2, "reconcile", hint.Job.Event.ID))
	h.ok(jc(JobCommand{CompleteAction: &CompleteJobAction{JobOwner: next, Sequence: 2, Status: EffectSucceeded, Result: []byte(`{"id":"export-1","status":"succeeded","result":"b2s="}`)}}))
	finish := jc(JobCommand{Advance: &AdvanceJob{JobOwner: next, ExpectedStep: 3, Kind: JobComplete, Status: JobSucceeded, Quiescent: true}})
	h.reject(finish, "effect_uncertain")
	finish.Job.Advance.Result = []byte("ok")
	require.Nil(t, h.ok(finish).Job.Run.Reservation)
	require.Zero(t, lifeUsage(h).Running)
	require.Zero(t, lifeUsage(h).HeldResources)
	require.Equal(t, []JobResourceAllocation{peer}, poolRead(h, "pool").Allocations)
	require.Equal(t, ResourceAvailable, poolRead(h, "singleton").State)
	require.False(t, poolRead(h, "singleton").CanClaim(), "maintenance remains in force")
	require.Equal(t, accepted, h.ok(wait), "replaying the original wait cannot recreate its allocation")
	require.Zero(t, lifeUsage(h).HeldResources)
}

func TestReservationTimerKeepsOriginalDeadlineAndCharge(t *testing.T) {
	h, first := reservationFixture(t, false, 10)
	start := h.at
	reservationSubmit(h, first, pendingReport)
	run := h.ok(reservationWait(h, first, 1)).Job.Run
	until := run.Lifecycle.Deadline
	require.Equal(t, start.Add(run.Lifecycle.Policy.MaxResourceHoldTime), until)
	for i, attempt := range []string{"second", "third"} {
		ack := jc(JobCommand{Wake: &WakeJob{TenantID: "t", RunID: "r", WakeAt: run.WakeAt}})
		h.reject(ack, "not_due")
		h.reject(poolClaim(h, "t", "r"), "not_ready")
		h.at = run.WakeAt
		h.ok(ack)
		h.reject(ack, "not_due")
		owner := h.claimJob("t", "r", attempt)
		renewed := h.ok(jc(JobCommand{Renew: &RenewJob{JobOwner: owner, LeaseUntil: h.at.Add(2 * time.Minute)}})).Job.Run
		require.Equal(t, until, renewed.Lifecycle.Deadline)
		require.Equal(t, start, renewed.Lifecycle.HeldAt)
		for _, id := range run.Resources {
			unit := poolRead(h, id).AllocationFor(renewed)
			require.NotNil(t, unit)
			require.EqualValues(t, 1, unit.Epoch)
			require.Equal(t, renewed.LeaseUntil, unit.LeaseUntil)
		}
		h.ok(reservationAction(owner, run.Step, "poll", ""))
		h.ok(jc(JobCommand{CompleteAction: &CompleteJobAction{JobOwner: owner, Sequence: uint64(i + 2), Status: EffectSucceeded, Result: []byte(pendingReport)}}))
		run = h.ok(reservationWait(h, owner, run.Step+1)).Job.Run
		require.Equal(t, until, run.Lifecycle.Deadline)
		require.Equal(t, start, run.Lifecycle.HeldAt)
		require.Zero(t, lifeUsage(h).Running)
		require.EqualValues(t, 2, lifeUsage(h).HeldResources)
		require.EqualValues(t, i+2, run.AttemptCount)
		require.Equal(t, attempt, run.LastAttemptID)
		restoreDependencyState(t, h)
	}
	h.at = until
	require.Equal(t, JobUnknown, h.ok(lifeExpiry(run)).Job.Run.Status)
	require.EqualValues(t, 2, lifeUsage(h).HeldResources)
	for _, id := range run.Resources {
		a := poolRead(h, id).Reservations()[0]
		require.Equal(t, ResourceBlocked, a.State)
		require.Equal(t, "third", a.AttemptID)
		h.ok(poolClear(id, 1))
	}
	require.Zero(t, lifeUsage(h).HeldResources)
}

func TestReservationTerminationPreservesRecoveryAndRetention(t *testing.T) {
	for _, stop := range []string{"cancel", "revoke", "attempt budget", "lease loss", "cancel while attached"} {
		t.Run(stop, func(t *testing.T) {
			attempts := uint64(10)
			if stop == "attempt budget" {
				attempts = 1
			}
			h, first := reservationFixture(t, false, attempts)
			reservationSubmit(h, first, pendingReport)
			run := h.ok(reservationWait(h, first, 1)).Job.Run
			cancel := jc(JobCommand{Cancel: &CancelJob{TenantID: "t", RunID: "r", Reason: "abandon operation"}})
			var stopCommand StateCommand
			switch stop {
			case "cancel":
				stopCommand = cancel
			case "revoke":
				stopCommand = lifeChange("t", "r", djob.JobLifecycleChange{ExpectedRevision: 1, Revoke: true})
			case "attempt budget":
				require.True(t, run.Lifecycle.Elapsed)
				stopCommand = lifeExpiry(run)
			default:
				h.at = run.WakeAt
				h.ok(jc(JobCommand{Wake: &WakeJob{TenantID: "t", RunID: "r", WakeAt: run.WakeAt}}))
				owner := h.claimJob("t", "r", "second")
				if stop == "lease loss" {
					h.at = h.at.Add(time.Minute)
					stopCommand = jc(JobCommand{Expire: &ExpireJob{JobOwner: owner, LeaseUntil: h.at}})
				} else {
					h.ok(cancel)
					stopCommand = jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, ExpectedStep: 2, Kind: JobComplete, Status: JobCancelled, Quiescent: true}})
				}
			}
			stopCommand.RequestID, stopCommand.At = "stop", h.at
			reply := h.ok(stopCommand)
			run = reply.Job.Run
			require.Nil(t, run.Reservation)
			require.Empty(t, run.OwnerID)
			require.Zero(t, lifeUsage(h).Running)
			require.EqualValues(t, 2, lifeUsage(h).HeldResources)
			for _, id := range run.Resources {
				slots := poolRead(h, id).Reservations()
				require.Len(t, slots, 1)
				require.Equal(t, ResourceBlocked, slots[0].State)
				require.Equal(t, run.LastAttemptID, slots[0].AttemptID)
				h.reject(poolClear(id, 2), "stale_owner")
			}
			if stop == "cancel" || stop == "cancel while attached" {
				require.Equal(t, JobCancelled, run.Status)
			} else {
				require.Equal(t, JobUnknown, run.Status)
				run = h.ok(jc(JobCommand{Resolve: &ResolveJob{TenantID: "t", RunID: "r", ExpectedStep: run.Step, Actor: "operator", Reason: "confirmed outcome", Status: JobFailed}})).Job.Run
			}
			h.reject(jc(purge("t", "r", run.Step, h.at, 128)), "job_protected")
			clear := poolClear("pool", 1)
			clear.RequestID, clear.At = "clear-pool", h.at
			cleared := h.ok(clear)
			require.EqualValues(t, 1, lifeUsage(h).HeldResources)
			h.reject(jc(purge("t", "r", run.Step, h.at, 128)), "job_protected")
			restoreDependencyState(t, h)
			require.Equal(t, reply, h.ok(stopCommand))
			require.Equal(t, cleared, h.ok(clear))
			h.reject(poolClear("pool", 1), "stale_owner")
			require.EqualValues(t, 1, lifeUsage(h).HeldResources)
			h.ok(poolClear("singleton", 1))
			require.Zero(t, lifeUsage(h).HeldResources)
			require.True(t, h.ok(jc(purge("t", "r", run.Step, h.at, 128))).Job.Deletion.CleanupComplete)
		})
	}
}

func TestReservationCannotReleaseOrReplaceUnresolvedOperation(t *testing.T) {
	h, owner := reservationFixture(t, false, 10)
	h.reject(reservationAction(owner, 0, "poll", ""), "invalid")
	h.reject(reservationAction(owner, 0, "submit", ""), "invalid") // Extra payload.
	h.reject(reservationWait(h, owner, 0), "not_ready")
	reservationSubmit(h, owner, pendingReport)
	for _, tc := range []struct {
		change func(*AdvanceJob)
		code   string
	}{
		{func(c *AdvanceJob) { c.Quiescent = false }, "not_quiescent"},
		{func(c *AdvanceJob) { c.ReleaseOnWait = true }, "invalid"},
		{func(c *AdvanceJob) { c.ReserveOnWait = false }, "invalid"},
		{func(c *AdvanceJob) { c.ReserveOnWait = false; c.ReleaseOnWait = true }, "invalid"},
		{func(c *AdvanceJob) { c.Kind = JobCheckpoint; c.ReserveOnWait = false }, "invalid"},
		{func(c *AdvanceJob) { c.Kind = JobComplete; c.Status = JobFailed }, "invalid"},
		{func(c *AdvanceJob) { c.WaitKey = handlers.OperationKey("other") }, "not_ready"},
		{func(c *AdvanceJob) { c.State = nil }, "not_ready"},
		{func(c *AdvanceJob) { c.WakeAt = h.at.Add(2 * time.Hour) }, "not_ready"},
	} {
		c := reservationWait(h, owner, 1)
		tc.change(c.Job.Advance)
		h.reject(c, tc.code)
		require.Equal(t, ResourceOwned, poolRead(h, "singleton").State)
	}
	for _, status := range []JobStatus{JobFailed, JobSucceeded, JobCancelled} {
		h.reject(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, ExpectedStep: 1, Kind: JobComplete, Status: status, Quiescent: true}}), "effect_uncertain")
	}
	h.reject(reservationAction(owner, 1, "cancel", ""), "invalid")
	run := h.ok(reservationWait(h, owner, 1)).Job.Run
	h.at = run.WakeAt
	h.ok(jc(JobCommand{Wake: &WakeJob{TenantID: "t", RunID: "r", WakeAt: run.WakeAt}}))
	next := h.claimJob("t", "r", "next")
	h.reject(reservationWait(h, next, 2), "not_ready")
	h.reject(reservationAction(next, 2, "submit", ""), "invalid")
	h.reject(reservationAction(next, 2, "cancel", ""), "invalid")
	h.ok(reservationAction(next, 2, "poll", ""))
	h.ok(jc(JobCommand{CompleteAction: &CompleteJobAction{JobOwner: next, Sequence: 2, Status: EffectSucceeded, Result: []byte(`{"id":"other","status":"succeeded"}`)}}))
	finish := jc(JobCommand{Advance: &AdvanceJob{JobOwner: next, ExpectedStep: 3, Kind: JobComplete, Status: JobSucceeded, Quiescent: true}})
	h.reject(finish, "effect_uncertain")
	finish.Job.Advance.Status = JobUnknown
	h.ok(finish)
	require.EqualValues(t, 2, lifeUsage(h).HeldResources)
	require.Equal(t, ResourceBlocked, poolRead(h, "singleton").State)
}

func TestReservationProofOfAcceptanceAndRefusal(t *testing.T) {
	for _, report := range []string{"", `{"id":"","status":"pending"}`, `{"id":"export-1","status":"pending","status":"pending"}`, `{"id":"export-1","status":"pending","error":"oops"}`, `{"id":"export-1","status":"succeeded"}`} {
		h, owner := reservationFixture(t, false, 10)
		reservationSubmit(h, owner, report)
		h.reject(reservationWait(h, owner, 1), "effect_uncertain")
		h.reject(reservationAction(owner, 1, "reconcile", ""), "effect_uncertain")
		c := jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, ExpectedStep: 1, Kind: JobComplete, Status: JobFailed, Quiescent: true}})
		h.reject(c, "effect_uncertain")
		c.Job.Advance.Status = JobUnknown
		h.ok(c)
		require.EqualValues(t, 2, lifeUsage(h).HeldResources)
		require.Equal(t, ResourceBlocked, poolRead(h, "singleton").State)
	}
	h, owner := reservationFixture(t, false, 10)
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobDoAction, Operation: "submit"}}))
	h.ok(jc(JobCommand{CompleteAction: &CompleteJobAction{JobOwner: owner, Sequence: 1, Status: EffectFailed, Error: "rejected"}}))
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, ExpectedStep: 1, Kind: JobComplete, Status: JobFailed, Error: "rejected", Quiescent: true}}))
	require.Zero(t, lifeUsage(h).HeldResources)
}

func TestReservationRemoteCancellationRequiresIndependentConfirmation(t *testing.T) {
	h, owner := reservationFixture(t, false, 10)
	reservationSubmit(h, owner, pendingReport)
	h.ok(reservationWait(h, owner, 1))
	h.at = h.at.Add(3 * time.Second)
	eventID := handlers.OperationCancelID("export-1")
	h.ok(jc(JobCommand{Signal: &SignalJob{TenantID: "t", RunID: "r", Key: handlers.OperationKey("export-1"), EventID: eventID}}))
	next := h.claimJob("t", "r", "next")
	h.ok(reservationAction(next, 2, "cancel", eventID))
	h.ok(jc(JobCommand{CompleteAction: &CompleteJobAction{JobOwner: next, Sequence: 2, Status: EffectSucceeded, Result: []byte(pendingReport)}}))
	finish := jc(JobCommand{Advance: &AdvanceJob{JobOwner: next, ExpectedStep: 3, Kind: JobComplete, Status: JobCancelled, Quiescent: true}})
	h.reject(finish, "effect_uncertain")
	h.reject(reservationAction(next, 3, "cancel", ""), "effect_uncertain")
	h.reject(reservationAction(next, 3, "reconcile", ""), "poll_too_soon")
	h.at = h.at.Add(time.Second)
	h.ok(reservationAction(next, 3, "reconcile", ""))
	h.ok(jc(JobCommand{CompleteAction: &CompleteJobAction{JobOwner: next, Sequence: 3, Status: EffectSucceeded, Result: []byte(`{"id":"export-1","status":"cancelled"}`)}}))
	finish.Job.Advance.ExpectedStep = 4
	require.Equal(t, JobCancelled, h.ok(finish).Job.Run.Status)
	require.Zero(t, lifeUsage(h).HeldResources)
}

func TestReservationMissingEpochRejectsWholeTransfer(t *testing.T) {
	h, owner := reservationFixture(t, false, 10)
	reservationSubmit(h, owner, pendingReport)
	run := h.ok(reservationWait(h, owner, 1)).Job.Run
	h.at = run.WakeAt
	h.ok(jc(JobCommand{Wake: &WakeJob{TenantID: "t", RunID: "r", WakeAt: run.WakeAt}}))
	first, last := poolRead(h, "pool"), poolRead(h, "singleton")
	last.Epoch++
	require.NoError(t, h.db.db.Update(func(tx *bbolt.Tx) error {
		return writeRecord(tx, jobResourcesBucket, "singleton", last)
	}))
	before := lifeUsage(h)
	h.reject(poolClaim(h, "t", "r"), "stale_owner")
	h.reject(jc(JobCommand{Cancel: &CancelJob{TenantID: "t", RunID: "r", Reason: "abandon"}}), "stale_owner")
	require.Equal(t, before, lifeUsage(h))
	require.Equal(t, first, poolRead(h, "pool"))
	require.Equal(t, last, poolRead(h, "singleton"))
	page, err := h.db.ListDispatchJobs(nil, 8, nil)
	require.NoError(t, err)
	require.Empty(t, page.Entries)
}

func TestReservationVersionFencesDefinitionsAndPinnedTriggers(t *testing.T) {
	h := newChannelHarness(t)
	h.ok(poolSpec("singleton", 1, 0))
	h.job("t", "group", "dummy", "driver", "singleton")
	def := JobDefinition{TenantID: "t", ID: "work", GroupID: "group", Runtime: StepRuntime, BindingID: "driver", Handler: "operation", HandlerVersion: "1",
		Input: []byte(`{"timeout_ns":3600000000000,"reserve_on_wait":true}`)}
	// Simulate replay of an old v8 log containing a then-unknown key. Even
	// direct FSM callers cannot supply the internal registration marker.
	def.ReservationProfile = true
	old := jc(JobCommand{PutDefinition: &PutJobDefinition{Definition: def}})
	old.RequestID, old.At = "legacy", h.at
	require.Equal(t, JobReservationCommandVersion, old.CommandVersion())
	require.Equal(t, JobCommandVersion, old.versionForEnvelope(JobCommandVersion))
	h.index++
	out := h.db.ApplyEntries([]commit.Entry{logEntry(t, h.index, Command{Type: CmdState, Version: JobCommandVersion, State: &old})})
	require.NoError(t, out.Error)
	require.NoError(t, out.StateResults[0].Err())
	require.False(t, out.StateResults[0].Job.Definition.ReservationProfile)
	trigger := h.eventTrigger("t", "legacy", "provider", 2)
	require.False(t, trigger.Template.Definition.ReservationProfile)
	def.ReservationProfile = false
	current := h.ok(jc(JobCommand{PutDefinition: &PutJobDefinition{Definition: def, ExpectedRevision: 1}}))
	require.True(t, current.Job.Definition.ReservationProfile)
	restoreDependencyState(t, h)
	activated := h.ok(jc(activation("t", "legacy", "provider", "e", h.at))).Job.Activation
	claim := poolClaim(h, "t", activated.RunID)
	legacy := h.ok(claim).Job.Run
	require.False(t, legacy.Definition.ReservationProfile)
	require.Nil(t, legacy.Reservation)
	owner := claim.Job.Claim.JobOwner
	wait := jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobWait, WaitKey: "legacy", Quiescent: true, ReserveOnWait: true}})
	h.reject(wait, "invalid")
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobComplete, Status: JobUnknown, Quiescent: true}}))
	require.Equal(t, ResourceAvailable, poolRead(h, "singleton").State, "ordinary singleton maintains its historical release semantics")
	start := jc(JobCommand{Launch: &LaunchJob{TenantID: "t", RunID: "new", DefinitionID: "work", DefinitionRevision: 2}})
	require.True(t, h.ok(start).Job.Run.Definition.ReservationProfile)
	accepted := h.ok(poolClaim(h, "t", "new"))
	require.Equal(t, []uint64{2}, accepted.Job.Run.Reservation.Epochs)
	cloned := accepted.Clone()
	cloned.Job.Run.Reservation.Epochs[0]++
	require.EqualValues(t, 2, accepted.Job.Run.Reservation.Epochs[0], "mutation receipts cannot alias reservation state")
}

func TestReservationRegistrationAndPhysicalResourceBoundaries(t *testing.T) {
	h := newChannelHarness(t)
	h.ok(poolSpec("logical", 1, 0))
	h.ok(StateCommand{Configure: &ConfigureChannel{ID: "gateway", GatewayID: "gateway", Protocol: "fake", Endpoint: "test:1"}})
	h.ok(jc(JobCommand{PutResource: &PutJobResource{Spec: ResourceSpec{ID: "gateway", Capacity: 1, Duplex: "none", ChannelID: "gateway"}}}))
	h.job("t", "all", "dummy", "driver", "logical", "half", "gateway")
	cfg := JobDefinition{TenantID: "t", ID: "work", Runtime: StepRuntime, BindingID: "driver", Handler: "operation", HandlerVersion: "1"}
	for _, input := range []string{
		`{"reserve_on_wait":true}`,
		`{"reserve_on_wait":true,"timeout_ns":100,"release_on_wait":true}`,
		`{"reserve_on_wait":true,"timeout_ns":100,"reserve_on_wait":false}`,
		`{"reserve_on_wait":true,"timeout_ns":100,"unknown":true}`,
	} {
		cfg.Input = []byte(input)
		h.reject(jc(JobCommand{PutDefinition: &PutJobDefinition{Definition: cfg}}), "invalid")
	}
	cfg.Input = []byte(`{"reserve_on_wait":true,"timeout_ns":3600000000000}`)
	missing := cfg
	missing.BindingID = ""
	h.reject(jc(JobCommand{PutDefinition: &PutJobDefinition{Definition: missing}}), "invalid")
	launch := func(revision uint64) StateCommand {
		return jc(JobCommand{Launch: &LaunchJob{TenantID: "t", RunID: "r", DefinitionID: "work", DefinitionRevision: revision}})
	}
	for i, ids := range [][]string{nil, {"half"}, {"logical", "gateway"}, {"logical"}} {
		cfg.Resources = ids
		h.ok(jc(JobCommand{PutDefinition: &PutJobDefinition{Definition: cfg, ExpectedRevision: uint64(i)}}))
		if i < 3 {
			h.reject(launch(uint64(i+1)), "invalid")
		}
	}
	h.ok(launch(4))
	h.ok(jc(JobCommand{PutResource: &PutJobResource{ExpectedRevision: 1, Spec: ResourceSpec{ID: "logical", Capacity: 1, Duplex: "full"}}}))
	h.reject(poolClaim(h, "t", "r"), "invalid")
	require.Zero(t, lifeUsage(h).HeldResources)
	page, err := h.db.ListDispatchJobs(nil, 8, nil)
	require.NoError(t, err)
	require.Empty(t, page.Entries)
	h.ok(poolSpec("logical", 1, 2))
	require.NotNil(t, h.ok(poolClaim(h, "t", "r")).Job.Run.Reservation)
}

func TestReservationReattachmentChecksFreshQuotaAndWorkerAdmission(t *testing.T) {
	h, owner := reservationFixture(t, false, 10)
	// New jobs in this group use the updated, resource-free snapshot.
	h.ok(jc(JobCommand{PutTenant: &PutJobTenant{ExpectedRevision: 1, Tenant: JobTenant{ID: "t", MaxRunning: 1}}}))
	h.ok(jc(JobCommand{PutGroup: &PutJobGroup{ExpectedRevision: 1, Group: JobGroup{TenantID: "t", ID: "group", Runtime: StepRuntime, MaxRunning: 1}}}))
	h.launch("t", "dummy", "other")
	h.reject(poolClaim(h, "t", "other"), "quota_exceeded")
	reservationSubmit(h, owner, pendingReport)
	run := h.ok(reservationWait(h, owner, 1)).Job.Run
	expired, err := h.db.ListExpiredJobClaims(h.at.Add(time.Hour), nil, 8)
	require.NoError(t, err)
	require.Empty(t, expired.Runs)
	due, err := h.db.ListDueJobTimers(run.WakeAt, nil, 8)
	require.NoError(t, err)
	require.Len(t, due.Runs, 1)
	require.Equal(t, run.ID, due.Runs[0].ID)
	other := h.claimJob("t", "other", "a")
	h.at = run.WakeAt
	h.ok(jc(JobCommand{Wake: &WakeJob{TenantID: "t", RunID: "r", WakeAt: run.WakeAt}}))
	h.reject(poolClaim(h, "t", "r"), "quota_exceeded")
	h.ok(jc(JobCommand{PutTenant: &PutJobTenant{ExpectedRevision: 2, Tenant: JobTenant{ID: "t", MaxRunning: 2}}}))
	h.reject(poolClaim(h, "t", "r"), "quota_exceeded") // Group limit still applies.
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: other, Kind: JobComplete, Status: JobSucceeded, Quiescent: true}}))
	enroll := enrollmentCommand("replacement", "enroll", 0, "first")
	enroll.WorkerEnrollment.TenantID = "t"
	h.ok(enroll)
	claim := poolClaim(h, "t", "r")
	claim.Job.Claim.OwnerID = "remote-worker/1/replacement/session/new"
	h.reject(claim, "worker_denied")
	claim.WorkerAdmission = &WorkerAdmission{WorkerID: "replacement", CredentialHash: enroll.WorkerEnrollment.CredentialHash, Enrolled: true}
	rotate := enrollmentCommand("replacement", "rotate", 1, "second")
	rotate.WorkerEnrollment.TenantID = "t"
	h.ok(rotate)
	h.reject(claim, "worker_denied")
	require.Zero(t, lifeUsage(h).Running)
	require.EqualValues(t, 2, lifeUsage(h).HeldResources)
	require.Equal(t, ResourceReserved, poolRead(h, "singleton").State)
	claim.WorkerAdmission.CredentialHash = rotate.WorkerEnrollment.CredentialHash
	attached := h.ok(claim).Job.Run
	require.Equal(t, run.Reservation, attached.Reservation)
	require.Equal(t, claim.Job.Claim.OwnerID, attached.OwnerID)
	require.EqualValues(t, 1, lifeUsage(h).Running)
	require.EqualValues(t, 2, lifeUsage(h).HeldResources)
}

func TestReservationPauseDuringCleanupAndExhaustedEpoch(t *testing.T) {
	h, owner := reservationFixture(t, true, 10)
	reservationSubmit(h, owner, pendingReport)
	wait := reservationWait(h, owner, 1)
	h.ok(interactiveChange("writer", djob.JobControlChange{ExpectedRevision: 1, Pause: true}))
	run := h.ok(wait).Job.Run
	require.Equal(t, JobPaused, run.Status)
	require.Empty(t, run.OwnerID)
	require.EqualValues(t, 1, lifeUsage(h).Paused)
	require.Zero(t, lifeUsage(h).Running)
	require.EqualValues(t, 2, lifeUsage(h).HeldResources)
	pool := poolRead(h, "pool")
	pool.Epoch = math.MaxUint64
	require.NoError(t, h.db.db.Update(func(tx *bbolt.Tx) error {
		return writeRecord(tx, jobResourcesBucket, "pool", pool)
	}))
	require.False(t, pool.CanClaim(), "no new epoch can be issued")
	h.at = run.WakeAt
	require.Equal(t, JobReady, h.ok(interactiveChange("writer", djob.JobControlChange{ExpectedRevision: 2, Resume: true})).Job.Run.Status)
	next := h.claimJob("t", "r", "next")
	peer := poolRead(h, "pool")
	require.Equal(t, uint64(math.MaxUint64), peer.Epoch)
	require.EqualValues(t, 1, peer.Allocations[0].Epoch)
	require.Equal(t, next.AttemptID, peer.Allocations[0].AttemptID)
}

func TestReservationCancellationCannotAdvanceSharedResourceClock(t *testing.T) {
	h, owner := reservationFixture(t, false, 10)
	reservationSubmit(h, owner, pendingReport)
	h.ok(reservationWait(h, owner, 1))
	h.at = h.at.Add(time.Second)

	// A client can identify its cancellation with a future timestamp.
	// Only the controller's observation may advance the shared pool clock.
	cancel := jc(JobCommand{Cancel: &CancelJob{TenantID: "t", RunID: "r", Reason: "stop export"}})
	cancel.At, cancel.JobObservedAt = h.at.Add(24*time.Hour), h.at
	run := h.ok(cancel).Job.Run
	require.Equal(t, JobCancelled, run.Status)
	require.Equal(t, cancel.At, run.CancelRequestedAt)
	require.EqualValues(t, 2, lifeUsage(h).HeldResources)
	for _, id := range run.Resources {
		r := poolRead(h, id)
		require.Equal(t, h.at, r.LastTransition)
		slots := r.Reservations()
		require.Len(t, slots, 1)
		require.Equal(t, ResourceBlocked, slots[0].State)
		require.Equal(t, h.at, slots[0].LastTransition)
	}

	// Admission of a peer and operator recovery must both work immediately.
	h.job("peer", "group", "peer", "driver", "pool")
	h.launch("peer", "peer", "other")
	peer := h.claimJob("peer", "other", "second")
	h.ok(poolClear("pool", 1))
	h.ok(poolClear("singleton", 1))
	require.Zero(t, lifeUsage(h).HeldResources)
	remaining := poolRead(h, "pool").Reservations()
	require.Len(t, remaining, 1)
	require.Equal(t, peer.OwnerID, remaining[0].OwnerID)
}
