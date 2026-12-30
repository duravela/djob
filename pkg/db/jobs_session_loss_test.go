package db

import (
	"testing"
	"time"

	djob "github.com/duravela/djob/sdk/go"
	"github.com/stretchr/testify/require"
)

// A known action result and permission to continue the run are independent.
// Exercise the state machine directly so a worker cannot bypass this invariant.
func TestSessionLossFencesContinuationAfterRestore(t *testing.T) {
	for _, status := range []EffectStatus{EffectSucceeded, EffectFailed, EffectUnknown} {
		t.Run(string(status), func(t *testing.T) {
			h := newChannelHarness(t)
			h.job("t", "", "job", "binding")
			lifePolicy(h, "t", djob.DefaultJobLifecyclePolicy())
			h.launch("t", "job", "r")
			owner := h.claimJob("t", "r", "a")
			h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobDoAction, Operation: "submit"}}))
			report := CompleteJobAction{
				JobOwner: owner, Sequence: 1, Status: status,
				Result: []byte("receipt"), Error: "transport closed", SessionLost: true,
			}
			command := jc(JobCommand{CompleteAction: &report})
			command.RequestID, command.At = "record", h.at
			accepted := h.ok(command)
			require.True(t, accepted.Job.Action.SessionLost)
			require.Equal(t, accepted.Job.Action, accepted.Job.Run.PendingAction)
			usage := lifeUsage(h)
			restoreDependencyState(t, h)
			require.Equal(t, accepted, h.ok(command))
			contradiction := report
			contradiction.SessionLost = false
			changed := command
			changed.Job = &JobCommand{CompleteAction: &contradiction}
			h.reject(changed, "request_conflict")
			require.Equal(t, usage, lifeUsage(h))

			for _, advance := range []AdvanceJob{
				{Kind: JobDoAction, Operation: "again"},
				{Kind: JobWait, WaitKey: "completion", ReleaseOnWait: true, Quiescent: true},
				{Kind: JobCheckpoint},
				{Kind: JobComplete, Status: JobSucceeded, Quiescent: true},
				{Kind: JobComplete, Status: JobFailed, Quiescent: true},
				{Kind: JobComplete, Status: JobCancelled, Quiescent: true},
			} {
				advance.JobOwner, advance.ExpectedStep = owner, 1
				h.reject(jc(JobCommand{Advance: &advance}), "effect_uncertain")
			}
			h.reject(jc(JobCommand{Yield: &YieldJob{JobOwner: owner}}), "effect_uncertain")
			h.ok(dependencyChange("r", djob.JobControlChange{Pause: true}))
			h.reject(jc(JobCommand{Park: &ParkJob{JobOwner: owner, ExpectedStep: 1, Quiescent: true}}), "effect_uncertain")
			h.ok(jc(JobCommand{Cancel: &CancelJob{TenantID: "t", RunID: "r", Reason: "shutdown"}}))
			h.reject(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, ExpectedStep: 1, Kind: JobComplete, Status: JobCancelled, Quiescent: true}}), "effect_uncertain")
			final := h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, ExpectedStep: 1, Kind: JobComplete, Status: JobUnknown, Quiescent: true}})).Job.Run
			require.Equal(t, JobUnknown, final.Status)
			require.Empty(t, final.OwnerID)
			require.True(t, final.CancelRequested)
			require.EqualValues(t, 1, lifeUsage(h).Pending)
			h.at = h.at.Add(time.Second)
			resolved := h.ok(jc(JobCommand{Resolve: &ResolveJob{
				TenantID: "t", RunID: "r", ExpectedStep: final.Step, Actor: "ops",
				Reason: "verified provider outcome", Status: JobFailed,
			}})).Job.Run
			require.Equal(t, JobFailed, resolved.Status)
			require.Zero(t, lifeUsage(h).Pending)
			action, err := h.db.GetJobAction("t", "r", 1)
			require.NoError(t, err)
			require.Equal(t, accepted.Job.Action, action)
		})
	}
}
