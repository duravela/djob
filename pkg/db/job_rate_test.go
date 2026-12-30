package db

import (
	"fmt"
	"math"
	"math/rand"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/commit"
	"github.com/stretchr/testify/require"
	"go.etcd.io/bbolt"
)

func rateEdit(id string, rev uint64, p ResourceRatePolicy) StateCommand {
	return jc(JobCommand{SetRate: &SetResourceRate{ResourceID: id, ExpectedRevision: rev, Actor: "ops", Reason: "service contract", Policy: p}})
}

func TestResourceRateAgainstIntegerCreditModel(t *testing.T) {
	// Independent reference model: accumulate nanoseconds of credit up to
	// burst * interval, exchanging one interval for each admitted request.
	for _, burst := range []uint32{1, 2, 7, MaxResourceRateBurst} {
		for _, interval := range []time.Duration{time.Millisecond, 333333337 * time.Nanosecond, 24 * time.Hour} {
			rng := rand.New(rand.NewSource(439))
			r := JobResource{Rate: &ResourceRatePolicy{ClaimInterval: interval, ClaimBurst: burst}}
			at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			maximum := interval * time.Duration(burst)
			credit := maximum
			for i := 0; i < int(burst)+400; i++ {
				var step time.Duration
				if i >= int(burst) {
					step = time.Duration(rng.Int63n(int64(interval * 2)))
				}
				credit = min(maximum, credit+step)
				at = at.Add(step)
				before := r
				err := r.takeRate(at, false)
				if credit >= interval {
					require.NoError(t, err)
					credit -= interval
				} else {
					var blocked *CommandRejection
					require.ErrorAs(t, err, &blocked)
					require.Equal(t, at.Add(interval-credit), blocked.RetryAt)
					require.Equal(t, before, r)
				}
				require.Equal(t, at.Add(maximum-credit), r.ClaimFullAt)
				require.True(t, r.ActionFullAt.IsZero())
			}
		}
	}
}

func TestResourceRateAtomicClaimsExactRefillAndReplay(t *testing.T) {
	h := newChannelHarness(t)
	h.at = time.Now().UTC()
	for _, id := range []string{"a", "z"} {
		h.ok(poolSpec(id, 8, 0))
		burst := uint32(2)
		if id == "a" {
			burst = 4
		}
		h.ok(rateEdit(id, 1, ResourceRatePolicy{ClaimInterval: time.Minute, ClaimBurst: burst}))
	}
	h.job("t", "g", "job", "", "a", "z")
	h.job("peer", "g", "job", "", "a", "z")
	h.launch("t", "job", "one")
	h.launch("peer", "job", "one")
	h.launch("t", "job", "two")
	first := poolClaim(h, "t", "one")
	first.RequestID, first.At = "first", h.at
	ack := h.ok(first)
	h.ok(poolClaim(h, "peer", "one"))
	beforeA, beforeZ, usage := poolRead(h, "a"), poolRead(h, "z"), lifeUsage(h)
	require.Equal(t, h.at.Add(time.Minute), beforeZ.ClaimNextAt)
	page, err := h.db.ListDispatchJobs(nil, 8, nil)
	require.NoError(t, err)
	require.Empty(t, page.Entries)
	require.Equal(t, beforeZ.ClaimNextAt, page.RetryAt)
	require.Contains(t, h.diagnostic("t", "two").Gates, "resource_rate_claim")
	blocked := poolClaim(h, "t", "two")
	blocked.RequestID = "denied"
	// A caller timestamp is not the refill clock.
	blocked.At = h.at.Add(10 * time.Second)
	blocked.JobObservedAt = h.at.Add(time.Minute - time.Nanosecond)
	blocked.Job.Claim.LeaseUntil = h.at.Add(2 * time.Minute)
	denial := h.reject(blocked, "resource_rate_claim")
	require.Equal(t, beforeZ.ClaimNextAt, denial.Rejection.RetryAt)
	require.Equal(t, beforeA, poolRead(h, "a"))
	require.Equal(t, beforeZ, poolRead(h, "z"))
	require.Equal(t, usage, lifeUsage(h))
	restoreDependencyState(t, h)
	first.JobObservedAt = h.at.Add(time.Hour)
	blocked.JobObservedAt = first.JobObservedAt
	require.Equal(t, ack, h.ok(first))
	require.Equal(t, denial, h.reject(blocked, "resource_rate_claim"))
	require.Equal(t, beforeZ, poolRead(h, "z"))
	h.at = beforeZ.ClaimNextAt
	h.ok(poolClaim(h, "t", "two"))
	r := poolRead(h, "z")
	require.EqualValues(t, 3, r.Epoch)
	require.Equal(t, h.at.Add(time.Minute), r.ClaimNextAt)
}

func TestResourceRateActionRollbackKeepsEventAndCheckpoint(t *testing.T) {
	h := newChannelHarness(t)
	for i, id := range []string{"a", "b", "c"} {
		h.ok(poolSpec(id, 2, 0))
		h.ok(rateEdit(id, 1, ResourceRatePolicy{ActionInterval: time.Duration(i+1) * time.Second, ActionBurst: 1}))
	}
	h.job("t", "g", "job", "driver", "a", "b", "c")
	h.launch("t", "job", "r")
	owner := h.claimJob("t", "r", "first")
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobDoAction, Operation: "submit"}}))
	h.ok(jc(JobCommand{CompleteAction: &CompleteJobAction{JobOwner: owner, Sequence: 1, Status: EffectSucceeded}}))
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, ExpectedStep: 1, Kind: JobWait, WaitKey: "go", State: []byte("held")}}))
	h.ok(jc(JobCommand{Signal: &SignalJob{TenantID: "t", RunID: "r", EventID: "e", Key: "go"}}))
	eligibility := h.at.Add(3 * time.Second)
	h.at = h.at.Add(time.Second)
	before := poolRead(h, "a")
	usage := lifeUsage(h)
	require.Contains(t, h.diagnostic("t", "r").Gates, "resource_rate_action")
	step := jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, ExpectedStep: 2, Kind: JobDoAction, EventID: "e", Operation: "check", State: []byte("next")}})
	step.At, step.RequestID = h.at, "check"
	denied := h.reject(step, "resource_rate_action")
	require.Equal(t, eligibility, denied.Rejection.RetryAt)
	require.Equal(t, before, poolRead(h, "a"), "no partial debit")
	require.Equal(t, usage, lifeUsage(h))
	restoreDependencyState(t, h)
	v, err := h.db.GetJobView("t", "r")
	require.NoError(t, err)
	require.Equal(t, "held", string(v.Run.State))
	require.EqualValues(t, 1, v.Run.ActionCount)
	require.Equal(t, "e", v.Event.ID)
	require.True(t, v.Event.ConsumedAt.IsZero())
	h.at = eligibility
	step.JobObservedAt = h.at
	require.Equal(t, denied, h.reject(step, "resource_rate_action"))
	step.At, step.RequestID = h.at, "retry-check"
	ack := h.ok(step)
	require.EqualValues(t, 2, ack.Job.Action.Sequence)
	require.Equal(t, ack, h.ok(step))
	require.Equal(t, h.at.Add(3*time.Second), poolRead(h, "c").ActionFullAt)
	event, err := h.db.GetJobEvent("t", "r", "e")
	require.NoError(t, err)
	require.Equal(t, h.at, event.ConsumedAt)
}

func TestResourceRateReconfigurationCannotMintCredit(t *testing.T) {
	h := newChannelHarness(t)
	h.ok(poolSpec("p", 3, 0))
	p := ResourceRatePolicy{ClaimInterval: time.Second, ClaimBurst: 2, ActionInterval: time.Minute, ActionBurst: 1}
	h.ok(rateEdit("p", 1, p))
	h.job("t", "g", "job", "driver", "p")
	h.launch("t", "job", "a")
	h.launch("t", "job", "b")
	h.launch("t", "job", "c")
	a := h.claimJob("t", "a", "first")
	h.claimJob("t", "b", "first")
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: a, Kind: JobDoAction, Operation: "submit"}}))
	orig := poolRead(h, "p")
	h.reject(rateEdit("p", 1, p), "revision_conflict")
	h.reject(rateEdit("p", 2, p), "invalid")
	p.ClaimBurst = 5
	r := h.ok(rateEdit("p", 2, p))
	require.Empty(t, r.Job.Resource.Allocations)
	require.Equal(t, orig.ActionNextAt, r.Job.Resource.ActionNextAt)
	require.Equal(t, orig.ClaimFullAt, r.Job.Resource.ClaimNextAt)
	audit, err := h.db.GetJobResolution(r.RequestID)
	require.NoError(t, err)
	require.Equal(t, "set", audit.RateOperation)
	require.Equal(t, &p, audit.Rate)
	require.EqualValues(t, 3, audit.ResourceRevision)
	h.ok(poolHold("p", 3, true))
	clear := h.ok(rateEdit("p", 4, ResourceRatePolicy{}))
	require.Nil(t, clear.Job.Resource.Rate)
	require.NotNil(t, clear.Job.Resource.Maintenance)
	h.ok(rateEdit("p", 5, p))
	h.ok(poolHold("p", 6, false))
	restoreDependencyState(t, h)
	h.reject(poolClaim(h, "t", "c"), "resource_rate_claim")
	require.Equal(t, orig.Allocations, poolRead(h, "p").Allocations)
	h.at = orig.ClaimFullAt
	h.ok(poolClaim(h, "t", "c"))
	require.Equal(t, orig.ActionFullAt, poolRead(h, "p").ActionNextAt)
}

func TestResourceRateBoundariesAndActivation(t *testing.T) {
	h := newChannelHarness(t)
	h.ok(poolSpec("p", 1, 0))
	before := poolRead(h, "p")
	good := rateEdit("p", 1, ResourceRatePolicy{ClaimInterval: time.Second, ClaimBurst: 1})
	require.True(t, good.NeedsAdmission())
	require.False(t, good.Job.RecoveryWork())
	require.Equal(t, JobRateCommandVersion, good.CommandVersion())
	good.At, good.RequestID = h.at, "valid"
	forged := h.db.ApplyEntries([]commit.Entry{logEntry(t, h.index+1, Command{Type: CmdState, Version: JobCapacityCommandVersion, State: &good})})
	require.ErrorContains(t, forged.Error, "requires version 33")
	require.Equal(t, h.index, h.db.LastAppliedIndex())
	for i, p := range []ResourceRatePolicy{
		{ClaimInterval: time.Second}, {ClaimBurst: 1}, {ActionBurst: 1, ActionInterval: time.Millisecond - time.Nanosecond},
		{ClaimInterval: -time.Second, ClaimBurst: 1}, {ActionInterval: time.Hour, ActionBurst: math.MaxUint32},
		{ClaimInterval: 24*time.Hour + 1, ClaimBurst: 1},
	} {
		c := rateEdit("p", 1, p)
		c.RequestID = fmt.Sprint("bad-", i)
		h.reject(c, "invalid")
		require.Equal(t, before, poolRead(h, "p"))
	}
	require.NoError(t, h.db.db.View(func(tx *bbolt.Tx) error {
		require.Equal(t, []byte{jobRateFormat}, tx.Bucket(metadataBucket).Get(formatKey))
		return nil
	}))
	h.ok(good)
	r := poolRead(h, "p")
	now := h.at
	require.NoError(t, r.takeRate(now, false))
	require.Error(t, r.takeRate(now.Add(-time.Hour), false))
	require.Error(t, r.takeRate(time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC), false))
}
