package db

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/commit"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/duravela/djob/sdk/go/handlers"
	"github.com/stretchr/testify/require"
	"go.etcd.io/bbolt"
)

func callbackGrant(rev uint64) StateCommand {
	return interactiveChange("writer", djob.JobControlChange{
		ExpectedRevision: rev,
		GrantCallback:    &djob.OperationCallbackTarget{Subject: "provider", OperationID: "export-1"},
	})
}

func callbackHint(rev uint64, event string) StateCommand {
	return jc(JobCommand{OperationHint: &OperationHintJob{
		TenantID: "t", RunID: "r", Actor: "provider", OperationID: "export-1", EventID: event, GrantRevision: rev,
	}})
}

func callbackWait(t *testing.T, timeout time.Duration) *channelHarness {
	t.Helper()
	h := newChannelHarness(t)
	h.job("t", "", "dummy", "http")
	input, err := json.Marshal(handlers.OperationInput{Timeout: timeout, AllowCancelSignal: true})
	require.NoError(t, err)
	h.ok(jc(JobCommand{PutDefinition: &PutJobDefinition{Definition: JobDefinition{
		TenantID: "t", ID: "op", Runtime: StepRuntime, Handler: "operation", HandlerVersion: "1", BindingID: "http", Input: input,
	}}}))
	start := interactiveChange("writer", djob.JobControlChange{Launch: &djob.ControlledLaunch{DefinitionID: "op", DefinitionRevision: 1}})
	start.JobObservedAt = h.at
	h.ok(start)
	h.reject(callbackGrant(1), "not_ready")
	owner := h.claimJob("t", "r", "first")
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobDoAction, Operation: "submit"}}))
	h.reject(callbackGrant(1), "not_ready")
	h.ok(jc(JobCommand{CompleteAction: &CompleteJobAction{
		JobOwner: owner, Sequence: 1, Status: EffectSucceeded, Result: []byte(`{"id":"export-1","status":"pending"}`),
	}}))
	h.reject(callbackGrant(1), "not_ready")
	wait := handlers.OperationState{ID: "export-1", Phase: "wait", Deadline: h.at.Add(timeout)}
	state, err := json.Marshal(wait)
	require.NoError(t, err)
	h.ok(jc(JobCommand{Advance: &AdvanceJob{
		JobOwner: owner, ExpectedStep: 1, Kind: JobWait, WaitKey: handlers.OperationKey(wait.ID), WakeAt: wait.Deadline, State: state,
	}}))
	return h
}

func TestOperationCallbackGrantAndHintFences(t *testing.T) {
	h := callbackWait(t, time.Hour)
	h.reject(callbackHint(2, "e"), "resource_denied")
	h.reject(callbackGrant(0), "revision_conflict")
	wrong := callbackGrant(1)
	wrong.Job.Control.Change.GrantCallback.OperationID = "other"
	h.reject(wrong, "not_ready")
	wrong = callbackGrant(1)
	wrong.Job.Control.Actor = "stranger"
	h.reject(wrong, "resource_denied")
	wrong = callbackGrant(1)
	wrong.Job.Control.Change.Resume = true
	h.reject(wrong, "invalid")
	grant := callbackGrant(1)
	grant.RequestID = "grant"
	grant.At = h.at
	require.True(t, grant.NeedsAdmission())
	accepted := h.ok(grant)
	require.EqualValues(t, 2, observeAt(t, h.db, "r", h.index, h.index).Control.Revision)
	require.EqualValues(t, 2, accepted.Job.Run.Control.Callback.Revision)
	require.Equal(t, h.at.Add(time.Hour), accepted.Job.Run.Control.Callback.Deadline)
	for _, mutate := range []func(*OperationHintJob){
		func(c *OperationHintJob) { c.GrantRevision++ },
		func(c *OperationHintJob) { c.OperationID = "other" },
		func(c *OperationHintJob) { c.Actor = "other" },
		func(c *OperationHintJob) { c.RunID = "other" },
		func(c *OperationHintJob) { c.TenantID = "other" },
	} {
		cmd := callbackHint(2, "e")
		mutate(cmd.Job.OperationHint)
		h.reject(cmd, "resource_denied")
	}
	h.reject(callbackHint(2, handlers.OperationCancelID("export-1")), "invalid")
	h.reject(jc(JobCommand{Signal: &SignalJob{TenantID: "t", RunID: "r", Key: handlers.OperationKey("export-1"), EventID: "e"}}), "resource_denied")
	revoke := interactiveChange("writer", djob.JobControlChange{ExpectedRevision: 2, RevokeCallback: true})
	require.False(t, revoke.NeedsAdmission())
	require.True(t, revoke.Job.RecoveryWork())
	require.Nil(t, h.ok(revoke).Job.Run.Control.Callback)
	require.EqualValues(t, 3, observeAt(t, h.db, "r", h.index, h.index).Control.Revision)
	h.reject(callbackHint(2, "e"), "resource_denied")
	h.ok(callbackGrant(3))
	h.reject(callbackHint(2, "e"), "resource_denied")
	require.Zero(t, h.usage("t").InboxEvents)
	h.ok(interactiveChange("writer", djob.JobControlChange{Pause: true, ExpectedRevision: 4}))
	h.at = h.at.Add(3 * time.Second)
	notify := callbackHint(4, "e")
	notify.RequestID, notify.At, notify.JobObservedAt = "notify", grant.At, h.at
	require.True(t, notify.NeedsAdmission())
	event := h.ok(notify)
	changeIndex := h.index
	require.EqualValues(t, 5, observeAt(t, h.db, "r", h.index, changeIndex).Control.Revision)
	require.Equal(t, JobPaused, event.Job.Run.Status)
	require.Equal(t, h.at, event.Job.Event.At)
	require.Equal(t, handlers.OperationHintID("export-1", "e"), event.Job.Event.ID)
	require.Equal(t, handlers.OperationKey("export-1"), event.Job.Event.Key)
	require.Empty(t, event.Job.Event.Data)
	require.Equal(t, accepted.Job.Run.Lifecycle.LastProgress, event.Job.Run.Lifecycle.LastProgress)
	restoreDependencyState(t, h)
	require.Equal(t, event, h.ok(notify))
	h.ok(callbackHint(4, "e"))
	require.EqualValues(t, 5, observeAt(t, h.db, "r", h.index, changeIndex).Control.Revision)
	require.EqualValues(t, 1, h.usage("t").InboxEvents)
	change := interactiveChange("writer", djob.JobControlChange{ExpectedRevision: 5, Handover: &djob.JobHandover{Controller: "new"}})
	require.Nil(t, h.ok(change).Job.Run.Control.Callback)
	h.reject(callbackHint(4, "after-handover"), "resource_denied")
	require.Equal(t, event, h.ok(notify), "exact retry is still the original receipt")
	require.Equal(t, accepted, h.ok(grant), "historical grant receipt cannot reinstall it")
	mismatch := notify
	mismatch.Job = callbackHint(4, "changed").Job
	h.reject(mismatch, "request_conflict")
	h.reject(callbackGrant(6), "resource_denied")
	require.Equal(t, JobReady, h.ok(interactiveChange("new", djob.JobControlChange{ExpectedRevision: 6, Resume: true})).Job.Run.Status)
	view := dependencyView(t, h, "r")
	require.Equal(t, event.Job.Event, view.Event)
	require.Nil(t, view.Run.Control.Callback)
	require.EqualValues(t, 1, view.Run.ActionCount)
}

func TestOperationCallbackRetainsAdmissionAndSessionLoss(t *testing.T) {
	h := callbackWait(t, time.Hour)
	h.ok(callbackGrant(1))
	h.limits(JobLimits{TenantID: "t", MaxInboxEvents: 1})
	h.ok(callbackHint(2, "one"))
	before := lifeUsage(h)
	h.reject(callbackHint(2, "two"), "quota_exceeded")
	require.Equal(t, before, lifeUsage(h))
	require.EqualValues(t, 1, h.usage("t").InboxEvents)
	owner := h.claimJob("t", "r", "next")
	advance := jc(JobCommand{Advance: &AdvanceJob{
		JobOwner: owner, ExpectedStep: 2, Kind: JobDoAction, Operation: "reconcile",
		EventID: handlers.OperationHintID("export-1", "one"),
	}})
	h.reject(advance, "poll_too_soon")
	h.at = h.at.Add(time.Second)
	h.ok(advance)
	h.ok(jc(JobCommand{CompleteAction: &CompleteJobAction{
		JobOwner: owner, Sequence: 2, Status: EffectSucceeded, Result: []byte(`{"id":"export-1","status":"pending"}`), SessionLost: true,
	}}))
	restoreDependencyState(t, h)
	h.reject(callbackHint(2, "late"), "not_ready")
	h.reject(callbackGrant(2), "not_ready")
	run := dependencyView(t, h, "r").Run
	require.True(t, run.PendingAction.SessionLost)
	require.EqualValues(t, 2, run.ActionCount)
	require.Equal(t, EffectSucceeded, run.PendingAction.Status)
}

func TestOperationCallbackCannotBypassOwnerExpiryOrCancellation(t *testing.T) {
	for _, test := range []string{"lease expired", "cancel requested"} {
		t.Run(test, func(t *testing.T) {
			h := callbackWait(t, time.Hour)
			h.ok(callbackGrant(1))
			h.ok(callbackHint(2, "first"))
			h.claimJob("t", "r", "next")
			if test == "lease expired" {
				h.at = h.at.Add(time.Minute)
			} else {
				h.ok(interactiveChange("writer", djob.JobControlChange{ExpectedRevision: 2, Cancel: &djob.JobCancellation{Reason: "stop"}}))
			}
			before := dependencyView(t, h, "r").Run
			h.reject(callbackHint(2, "late"), "not_ready")
			require.Equal(t, before, dependencyView(t, h, "r").Run)
			require.EqualValues(t, 1, h.usage("t").InboxEvents)
		})
	}
}

func TestOperationCallbackDeadlineAndQuota(t *testing.T) {
	for _, tc := range []struct {
		name             string
		timeout, advance time.Duration
		code             string
	}{
		{"operation", time.Hour, time.Hour, "not_ready"},
		{"lifecycle", 12 * time.Hour, 6 * time.Hour, "lifecycle_expired"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := callbackWait(t, tc.timeout)
			h.ok(callbackGrant(1))
			cmd := callbackHint(2, "e")
			cmd.At = h.at
			cmd.JobObservedAt = h.at.Add(tc.advance)
			h.reject(cmd, tc.code)
			require.Zero(t, h.usage("t").InboxEvents)
			require.Equal(t, JobWaiting, dependencyView(t, h, "r").Run.Status)
		})
	}
	h := callbackWait(t, time.Hour)
	h.ok(callbackGrant(1))
	p := djob.DefaultJobLifecyclePolicy()
	p.MaxTenantHistoryBytes = lifeUsage(h).HistoryBytes
	lifePolicy(h, "t", p)
	h.reject(callbackHint(2, "e"), "lifecycle_limit")
	require.Zero(t, h.usage("t").InboxEvents)
	h.ok(interactiveChange("writer", djob.JobControlChange{ExpectedRevision: 2, RevokeCallback: true}))
	h.reject(callbackHint(2, "e"), "resource_denied")
}

func TestOperationCallbackVersionGuardAndHistoricalRetry(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	old := lifeLaunch("r")
	old.At, old.JobObservedAt, old.RequestID = h.at, h.at, "v30"
	h.index++
	r := h.db.ApplyEntries([]commit.Entry{logEntry(t, h.index, Command{Type: CmdState, Version: JobCoordinationCommandVersion, State: &old})})
	require.NoError(t, r.Error)
	require.NoError(t, r.StateResults[0].Err())
	format := func(expected byte) {
		require.NoError(t, h.db.db.View(func(tx *bbolt.Tx) error {
			require.Equal(t, []byte{expected}, tx.Bucket(metadataBucket).Get(formatKey))
			return nil
		}))
	}
	format(23)
	restoreDependencyState(t, h)
	for _, cmd := range []StateCommand{callbackGrant(0), interactiveChange("writer", djob.JobControlChange{RevokeCallback: true}), callbackHint(1, "e")} {
		cmd.At, cmd.RequestID = h.at, "mismatched"
		require.Equal(t, JobCallbackCommandVersion, cmd.CommandVersion())
		bad := h.db.ApplyEntries([]commit.Entry{logEntry(t, h.index+1, Command{Type: CmdState, Version: JobCoordinationCommandVersion, State: &cmd})})
		require.ErrorContains(t, bad.Error, "requires version 31")
		require.Equal(t, h.index, h.db.LastAppliedIndex())
	}
	format(23)
	h.reject(callbackGrant(0), "not_ready")
	format(24)
	require.Equal(t, r.StateResults[0], h.ok(old))
}

func TestOperationCallbackReceiptCompaction(t *testing.T) {
	h := callbackWait(t, time.Hour)
	grant := callbackGrant(1)
	grant.RequestID, grant.At = "grant", h.at
	h.ok(grant)
	notify := callbackHint(2, "e")
	notify.RequestID, notify.At = "notify", h.at
	eventID := h.ok(notify).Job.Event.ID
	owner := h.claimJob("t", "r", "done")
	run := h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, ExpectedStep: 2, Kind: JobComplete, Status: JobSucceeded, Quiescent: true, EventID: eventID}})).Job.Run
	h.reject(callbackHint(2, "new"), "not_ready")
	h.ok(jc(purge("t", "r", run.Step, h.at, MaxJobPurgeBatch)))
	h.ok(jc(compactReceipts("t", "r", run.Step, MaxJobPurgeBatch)))
	restoreDependencyState(t, h)
	retried := h.apply(notify)
	require.True(t, retried.Compacted)
	require.ErrorContains(t, retried.Err(), ReceiptCompactedCode)
	require.Equal(t, eventID, retried.Job.Event.ID)
	require.Nil(t, retried.Job.Run.Control)
	require.Empty(t, retried.Job.Event.Data)
	require.True(t, h.apply(grant).Compacted)
	require.Empty(t, h.fullRunReceipts("t", "r"))
}
