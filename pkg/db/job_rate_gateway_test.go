package db

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func gatewayRateHarness(t *testing.T, linked bool, policy ResourceRatePolicy) (*channelHarness, ChannelOwner) {
	t.Helper()
	h := newChannelHarness(t)
	h.ok(StateCommand{Configure: &ConfigureChannel{ID: "bus", GatewayID: "bus", Protocol: "fake", Endpoint: "test:502"}})
	spec := ResourceSpec{ID: "bus", Capacity: 1, Duplex: "half"}
	if linked {
		spec.ChannelID = "bus"
	}
	h.ok(jc(JobCommand{PutResource: &PutJobResource{Spec: spec}}))
	h.ok(jc(JobCommand{SetRate: &SetResourceRate{ResourceID: "bus", ExpectedRevision: 1, Actor: "operator", Reason: "service quota", Policy: policy}}))
	for _, id := range []string{"a", "b"} {
		h.ok(StateCommand{CreateRun: &CreateRun{ID: id, ChannelID: "bus", Executor: "fake"}})
	}
	before := poolRead(h, "bus")
	r := h.ok(StateCommand{Acquire: &AcquireChannel{ChannelID: "bus", OwnerID: "worker", LeaseUntil: h.at.Add(time.Hour)}})
	require.Equal(t, before, poolRead(h, "bus"), "acquiring an idle channel must not charge either rate")
	return h, ChannelOwner{ChannelID: "bus", OwnerID: "worker", Epoch: r.Channel.Epoch}
}

func TestGatewayRateAtomicAdmissionAndReplay(t *testing.T) {
	for _, test := range []struct {
		lane   string
		policy ResourceRatePolicy
	}{
		{"claim", ResourceRatePolicy{ClaimInterval: 10 * time.Second, ClaimBurst: 1, ActionInterval: time.Second, ActionBurst: 1}},
		{"action", ResourceRatePolicy{ClaimInterval: time.Second, ClaimBurst: 1, ActionInterval: 10 * time.Second, ActionBurst: 1}},
	} {
		t.Run(test.lane, func(t *testing.T) {
			h, owner := gatewayRateHarness(t, true, test.policy)
			first := claim(owner, "a", "attempt")
			first.RequestID, first.At, first.JobObservedAt = "first", h.at, h.at
			ack := h.ok(first)
			charged := poolRead(h, "bus")
			require.Equal(t, h.at.Add(test.policy.ClaimInterval), charged.ClaimNextAt)
			require.Equal(t, h.at.Add(test.policy.ActionInterval), charged.ActionNextAt)
			h.ok(StateCommand{StartAttempt: &StartAttempt{ChannelOwner: owner, RunID: "a", AttemptID: "attempt", ClaimToken: "attempt-token"}})
			h.ok(StateCommand{Finish: &FinishAttempt{ChannelOwner: owner, RunID: "a", AttemptID: "attempt", ClaimToken: "attempt-token", Outcome: AttemptSucceeded, Quiescent: true}})
			require.Equal(t, charged, poolRead(h, "bus"), "start and finish must not charge twice")
			// The submitter clock is ahead. Only the trusted observation may
			// refill either budget. Report the later of two depleted lanes.
			second := claim(owner, "b", "next")
			second.RequestID, second.At, second.JobObservedAt = "second", h.at.Add(10*time.Second), h.at.Add(time.Millisecond)
			denied := h.reject(second, "resource_rate_"+test.lane)
			require.Equal(t, second.At, denied.Rejection.RetryAt)
			partial := second
			partial.RequestID, partial.JobObservedAt = "partial", h.at.Add(time.Second)
			h.reject(partial, "resource_rate_"+test.lane)
			require.Equal(t, charged, poolRead(h, "bus"))
			next, err := h.db.GetRun("b")
			require.NoError(t, err)
			require.Zero(t, next.AttemptCount)
			require.Equal(t, RunReady, next.State)
			restoreDependencyState(t, h)
			first.JobObservedAt, second.JobObservedAt = second.At, second.At
			require.Equal(t, ack, h.ok(first), "a successful receipt cannot spend again")
			require.Equal(t, denied, h.reject(second, "resource_rate_"+test.lane), "a refused receipt must remain refused")
			require.Equal(t, charged, poolRead(h, "bus"))
			stale := claim(owner, "b", "attempt")
			stale.At = second.At
			h.reject(stale, "attempt_exists")
			require.Equal(t, charged, poolRead(h, "bus"), "invalid requests spend no units")
			second.RequestID = "fresh"
			h.ok(second)
			require.Equal(t, second.At.Add(test.policy.ActionInterval), poolRead(h, "bus").ActionNextAt)
		})
	}
}

func TestGatewayRateUnlinkedResourceIsIndependent(t *testing.T) {
	h, owner := gatewayRateHarness(t, false, ResourceRatePolicy{ClaimInterval: time.Minute, ClaimBurst: 1, ActionInterval: time.Minute, ActionBurst: 1})
	before := poolRead(h, "bus")
	h.ok(claim(owner, "a", "attempt"))
	h.ok(StateCommand{Finish: &FinishAttempt{ChannelOwner: owner, RunID: "a", AttemptID: "attempt", ClaimToken: "attempt-token", Outcome: AttemptSucceeded, Quiescent: true}})
	h.ok(claim(owner, "b", "second"))
	require.Equal(t, before, poolRead(h, "bus"))
}

func TestGatewayRateSharesBudgetsWithGenericWorkers(t *testing.T) {
	h, owner := gatewayRateHarness(t, true, ResourceRatePolicy{ClaimInterval: time.Second, ClaimBurst: 1, ActionInterval: 5 * time.Second, ActionBurst: 1})
	h.job("t", "group", "job", "binding", "bus")
	h.launch("t", "job", "r")
	h.ok(claim(owner, "a", "attempt"))
	h.ok(StateCommand{Finish: &FinishAttempt{ChannelOwner: owner, RunID: "a", AttemptID: "attempt", ClaimToken: "attempt-token", Outcome: AttemptSucceeded, Quiescent: true}})
	h.ok(StateCommand{Release: &ReleaseChannel{ChannelOwner: owner, Quiescent: true}})
	h.reject(poolClaim(h, "t", "r"), "resource_rate_claim")
	h.at = h.at.Add(time.Second)
	jobOwner := h.claimJob("t", "r", "first")
	action := jc(JobCommand{Advance: &AdvanceJob{JobOwner: jobOwner, Kind: JobDoAction, Operation: "measure"}})
	h.reject(action, "resource_rate_action")
	h.at = h.at.Add(4 * time.Second)
	h.ok(action)
	h.ok(jc(JobCommand{CompleteAction: &CompleteJobAction{JobOwner: jobOwner, Sequence: 1, Status: EffectSucceeded}}))
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: jobOwner, ExpectedStep: 1, Kind: JobComplete, Status: JobSucceeded, Quiescent: true}}))
	channel, err := h.db.GetChannel("bus")
	require.NoError(t, err)
	owner.Epoch = h.ok(StateCommand{Acquire: &AcquireChannel{ChannelID: "bus", ExpectedEpoch: channel.Epoch, OwnerID: owner.OwnerID, LeaseUntil: h.at.Add(time.Hour)}}).Channel.Epoch
	h.reject(claim(owner, "b", "attempt2"), "resource_rate_action")
	h.at = h.at.Add(5 * time.Second)
	h.ok(claim(owner, "b", "attempt2"))
}

// Both lanes are eligible, but the action refill would exceed the clock
// range. The tentative claim debit and the prospective attempt must vanish.
func TestGatewayRateSecondLaneFailureRollsBackClaim(t *testing.T) {
	h, owner := gatewayRateHarness(t, true, ResourceRatePolicy{ClaimInterval: time.Second, ClaimBurst: 1, ActionInterval: 24 * time.Hour, ActionBurst: 1})
	before := poolRead(h, "bus")
	c := claim(owner, "a", "attempt")
	c.JobObservedAt = time.Date(9999, 12, 31, 10, 0, 0, 0, time.UTC)
	h.reject(c, "exhausted")
	require.Equal(t, before, poolRead(h, "bus"))
	r, err := h.db.GetRun("a")
	require.NoError(t, err)
	require.Equal(t, RunReady, r.State)
	require.Zero(t, r.AttemptCount)
	channel, err := h.db.GetChannel("bus")
	require.NoError(t, err)
	require.Empty(t, channel.ActiveAttemptID)
}
