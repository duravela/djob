package db

import (
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/commit"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/stretchr/testify/require"
	"go.etcd.io/bbolt"
)

func poolSpec(id string, capacity uint32, revision uint64) StateCommand {
	return jc(JobCommand{PutResource: &PutJobResource{
		Spec: ResourceSpec{ID: id, Duplex: "none", Capacity: capacity}, ExpectedRevision: revision,
	}})
}

func poolRead(h *channelHarness, id string) *JobResource {
	h.t.Helper()
	p, err := h.db.GetJobResource(id)
	require.NoError(h.t, err)
	return p
}

func poolClaim(h *channelHarness, tenant, id string) StateCommand {
	// Deliberately reuse the same owner and attempt dimensions across runs.
	return jc(JobCommand{Claim: &ClaimJob{JobOwner: JobOwner{
		TenantID: tenant, RunID: id, OwnerID: "worker", AttemptID: "same",
	}, LeaseUntil: h.at.Add(time.Minute)}})
}

func poolClear(id string, epoch uint64) StateCommand {
	return jc(JobCommand{ResolveResource: &ResolveJobResource{
		ResourceID: id, Epoch: epoch, Actor: "operator", Reason: "verified backend idle", Quiescent: true,
	}})
}

func poolHold(id string, revision uint64, hold bool) StateCommand {
	return jc(JobCommand{SetMaintenance: &SetResourceMaintenance{
		ResourceID: id, ExpectedRevision: revision, Hold: hold, Actor: "operator", Reason: "service window",
	}})
}

func TestResourcePoolBatchAdmissionAndSnapshot(t *testing.T) {
	h := newChannelHarness(t)
	const n = MaxJobResourceCapacity
	h.ok(poolSpec("pool", n, 0))
	h.job("t", "group", "job", "", "pool")
	h.job("other", "group", "job", "", "pool")
	// Admit a single Raft batch, with every contender having seen the same
	// initially empty pool. All entries share one Bolt write transaction.
	var entries []commit.Entry
	for i := range n + 2 {
		tenant := []string{"t", "other"}[i%2]
		id := fmt.Sprint(i)
		h.launch(tenant, "job", id)
	}
	for i := range n + 2 {
		c := poolClaim(h, []string{"t", "other"}[i%2], fmt.Sprint(i))
		c.At, c.RequestID = h.at, fmt.Sprintf("claim-%d", i)
		h.index++
		entries = append(entries, logEntry(t, h.index, Command{Type: CmdState, Version: c.CommandVersion(), State: &c}))
	}
	out := h.db.ApplyEntries(entries)
	require.NoError(t, out.Error)
	require.Len(t, out.StateResults, n+2)
	for i, res := range out.StateResults {
		if i >= n {
			require.NotNil(t, res.Rejection)
			require.Equal(t, "resource_busy", res.Rejection.Code)
			continue
		}
		require.NoError(t, res.Err())
	}
	restoreDependencyState(t, h)
	p := poolRead(h, "pool")
	require.False(t, p.CanClaim())
	require.EqualValues(t, n, p.Epoch)
	require.Len(t, p.Allocations, n)
	require.Empty(t, p.OwnerID)
	for i, a := range p.Reservations() {
		require.EqualValues(t, i+1, a.Epoch)
		require.Equal(t, fmt.Sprint(i), a.RunID)
		require.Equal(t, ResourceOwned, a.State)
		require.Equal(t, &a, p.AllocationFor(out.StateResults[i].Job.Run))
	}
	require.EqualValues(t, n/2, lifeUsage(h).HeldResources)
	ready, err := h.db.ListDispatchJobs(nil, 128, nil)
	require.NoError(t, err)
	require.Empty(t, ready.Entries)
	// A repeated log delivery is idempotent and cannot mint new units.
	require.NoError(t, h.db.ApplyEntries(entries).Error)
	require.Equal(t, p, poolRead(h, "pool"))
}

func TestResourcePoolAtomicSetAndReclaim(t *testing.T) {
	h := newChannelHarness(t)
	h.at = time.Now().UTC().Add(-time.Second) // Dispatch discovery uses the local clock.
	h.ok(poolSpec("a", 2, 0))
	h.ok(poolSpec("z", 2, 0))
	h.job("t", "group", "job", "", "a", "z")
	h.job("peer", "group", "job", "", "z")
	h.launch("t", "job", "r")
	h.launch("peer", "job", "r")
	h.launch("t", "job", "next")
	first := poolClaim(h, "t", "r")
	first.RequestID, first.At = "first", h.at
	accepted := h.ok(first)
	peer := poolClaim(h, "peer", "r")
	h.ok(peer)
	a, z := poolRead(h, "a"), poolRead(h, "z")
	require.True(t, a.CanClaim())
	require.False(t, z.CanClaim())
	require.EqualValues(t, 1, z.AllocationFor(accepted.Job.Run).Epoch)
	require.EqualValues(t, 2, z.Epoch)
	candidate := poolClaim(h, "t", "next")
	candidate.RequestID, candidate.At = "contender", h.at
	before := lifeUsage(h)
	denied := h.reject(candidate, "resource_busy")
	require.Equal(t, before, lifeUsage(h))
	require.Equal(t, a, poolRead(h, "a"), "failed second acquisition must roll back the first")
	require.Equal(t, z, poolRead(h, "z"))
	h.reject(poolSpec("a", 4, 1), "resource_busy")
	owner := first.Job.Claim.JobOwner
	wait := jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobWait, WaitKey: "continue", ReleaseOnWait: true}})
	h.reject(wait, "not_quiescent")
	wait.Job.Advance.Quiescent = true
	h.ok(wait)
	require.Empty(t, poolRead(h, "a").Allocations)
	require.Equal(t, z.Allocations[1:], poolRead(h, "z").Allocations)
	ready, err := h.db.ListDispatchJobs(nil, 8, nil)
	require.NoError(t, err)
	require.Len(t, ready.Entries, 1)
	require.Equal(t, "next", ready.Entries[0].Record.Run.ID)
	restoreDependencyState(t, h)
	require.Equal(t, accepted, h.ok(first))
	require.Equal(t, denied, h.reject(candidate, "resource_busy"))
	require.Empty(t, poolRead(h, "a").Allocations)
	h.ok(jc(JobCommand{Signal: &SignalJob{TenantID: "t", RunID: "r", Key: "continue", EventID: "signal"}}))
	h.reject(poolClaim(h, "t", "r"), "stale_attempt")
	next := poolClaim(h, "t", "r")
	next.Job.Claim.AttemptID = "fresh"
	reclaimed := h.ok(next)
	require.EqualValues(t, 3, poolRead(h, "z").AllocationFor(reclaimed.Job.Run).Epoch)
	h.reject(jc(JobCommand{Renew: &RenewJob{JobOwner: owner, LeaseUntil: h.at.Add(time.Hour)}}), "stale_owner")
	h.reject(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobComplete, Status: JobFailed, Quiescent: true}}), "stale_owner")
	require.EqualValues(t, 2, lifeUsage(h).HeldResources)
	require.Len(t, poolRead(h, "z").Allocations, 2)
}

func TestResourcePoolIndependentLeaseClocks(t *testing.T) {
	h := newChannelHarness(t)
	h.ok(poolSpec("pool", 2, 0))
	h.job("t", "group", "job", "", "pool")
	for _, id := range []string{"first", "second", "third"} {
		h.launch("t", "job", id)
	}
	first, second := poolClaim(h, "t", "first"), poolClaim(h, "t", "second")
	h.ok(first)
	h.ok(second)
	owner := second.Job.Claim.JobOwner
	renew := jc(JobCommand{Renew: &RenewJob{JobOwner: owner, LeaseUntil: h.at.Add(3 * time.Minute)}})
	h.at = h.at.Add(30 * time.Second)
	h.ok(renew)
	h.at = h.at.Add(40 * time.Second)
	h.ok(renew)
	// This expiry was in flight before the peer's second renewal committed.
	lease := first.Job.Claim.LeaseUntil
	expiry := jc(JobCommand{Expire: &ExpireJob{JobOwner: first.Job.Claim.JobOwner, LeaseUntil: lease}})
	expiry.At = lease
	require.Equal(t, JobUnknown, h.ok(expiry).Job.Run.Status)
	h.reject(expiry, "stale_owner")
	h.reject(jc(JobCommand{Expire: &ExpireJob{JobOwner: owner, LeaseUntil: lease}}), "stale_owner")
	p := poolRead(h, "pool")
	require.Equal(t, ResourceOwned, p.State)
	require.Equal(t, h.at, p.LastTransition)
	require.Equal(t, ResourceBlocked, p.Allocations[0].State)
	require.Equal(t, lease, p.Allocations[0].LastTransition)
	require.Equal(t, renew.Job.Renew.LeaseUntil, p.Allocations[1].LeaseUntil)
	h.reject(poolClear("pool", 2), "stale_owner")
	clear := poolClear("pool", 1)
	clear.At = lease.Add(-time.Nanosecond)
	h.reject(clear, "stale_time")
	clear.At = lease
	h.ok(clear)
	require.Equal(t, p.Allocations[1:], poolRead(h, "pool").Allocations)
	third := poolClaim(h, "t", "third")
	third.At = lease
	h.reject(third, "stale_time")
	renew.At = lease
	h.reject(renew, "stale_time")
	h.ok(poolClaim(h, "t", "third"))
	require.EqualValues(t, 3, poolRead(h, "pool").Epoch)
	h.reject(poolClear("pool", 1), "stale_owner")
	require.EqualValues(t, 2, lifeUsage(h).HeldResources)
}

func TestResourcePoolHeldRecoveryIsEpochAndTenantScoped(t *testing.T) {
	h := newChannelHarness(t)
	h.ok(poolSpec("pool", 2, 0))
	for _, tenant := range []string{"t", "peer"} {
		h.job(tenant, "group", "job", "binding", "pool")
		h.launch(tenant, "job", "r")
		h.ok(poolClaim(h, tenant, "r"))
	}
	h.launch("t", "job", "next")
	first := poolClaim(h, "t", "r").Job.Claim.JobOwner
	second := poolClaim(h, "peer", "r").Job.Claim.JobOwner
	peerHeld := func() uint64 {
		u, err := h.db.GetJobLifecycleUsage("peer")
		require.NoError(t, err)
		return u.HeldResources
	}
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: first, Kind: JobDoAction, Operation: "submit"}}))
	h.ok(jc(JobCommand{CompleteAction: &CompleteJobAction{JobOwner: first, Sequence: 1, Status: EffectUnknown}}))
	complete := jc(JobCommand{Advance: &AdvanceJob{JobOwner: first, ExpectedStep: 1, Kind: JobComplete, Status: JobUnknown, Quiescent: true}})
	complete.At = h.at
	h.at = h.at.Add(time.Second)
	hold := h.ok(poolHold("pool", 1, true))
	require.Empty(t, hold.Job.Resource.Allocations)
	// The hold cannot fence an older result. Local quiescence cannot free
	// a unit occupied by an external operation of unknown outcome.
	h.ok(complete)
	until := h.at.Add(time.Minute)
	h.ok(jc(JobCommand{Renew: &RenewJob{JobOwner: second, LeaseUntil: until}}))
	h.at = until
	h.ok(jc(JobCommand{Expire: &ExpireJob{JobOwner: second, LeaseUntil: until}}))
	restoreDependencyState(t, h)
	p := poolRead(h, "pool")
	require.NotNil(t, p.Maintenance)
	require.Equal(t, ResourceBlocked, p.State)
	require.Len(t, p.Allocations, 2)
	require.EqualValues(t, 1, lifeUsage(h).HeldResources)
	require.EqualValues(t, 1, peerHeld())
	h.ok(jc(JobCommand{Resolve: &ResolveJob{TenantID: "peer", RunID: "r", Status: JobFailed, Actor: "operator", Reason: "verified no effect"}}))
	h.reject(jc(purge("peer", "r", 1, h.at, 128)), "job_protected")
	h.reject(poolSpec("pool", 1, 2), "resource_busy")
	unproven := poolClear("pool", 1)
	unproven.Job.ResolveResource.Quiescent = false
	h.reject(unproven, "not_quiescent")
	require.Equal(t, p, poolRead(h, "pool"))
	clear := poolClear("pool", 1)
	clear.RequestID, clear.At = "physical-recovery", h.at
	reply := h.ok(clear)
	require.Empty(t, reply.Job.Resource.Allocations)
	require.NotNil(t, reply.Job.Resource.Maintenance)
	require.Equal(t, p.Allocations[1:], poolRead(h, "pool").Allocations)
	require.Zero(t, lifeUsage(h).HeldResources)
	require.EqualValues(t, 1, peerHeld())
	audit, err := h.db.GetJobResolution(clear.RequestID)
	require.NoError(t, err)
	require.Equal(t, "t", audit.TenantID)
	require.Equal(t, "r", audit.RunID)
	require.EqualValues(t, 1, audit.Epoch)
	h.reject(poolClaim(h, "t", "next"), "resource_busy")
	h.at = h.at.Add(time.Second)
	h.ok(poolHold("pool", 2, false))
	p = poolRead(h, "pool")
	require.Nil(t, p.Maintenance)
	require.True(t, p.CanClaim())
	require.Equal(t, ResourceBlocked, p.State)
	require.Len(t, p.Allocations, 1)
	require.EqualValues(t, 2, p.Allocations[0].Epoch)
	stale := poolClaim(h, "t", "next")
	stale.At = clear.At
	h.reject(stale, "stale_time")
	h.ok(poolClaim(h, "t", "next"))
	restoreDependencyState(t, h)
	require.Equal(t, reply, h.ok(clear))
	h.reject(poolClear("pool", 1), "stale_owner")
	require.EqualValues(t, 1, peerHeld())
	h.ok(poolClear("pool", 2))
	require.Zero(t, peerHeld())
	require.EqualValues(t, 1, lifeUsage(h).HeldResources)
	require.EqualValues(t, 3, poolRead(h, "pool").Allocations[0].Epoch)
	require.True(t, h.ok(jc(purge("peer", "r", 1, h.at, 128))).Job.Deletion.CleanupComplete)
}

func TestResourcePoolLifecycleLimitAndDrain(t *testing.T) {
	h := newChannelHarness(t)
	const id = "shared\x00resource"
	h.ok(poolSpec(id, 3, 0))
	h.job("t", "group", "job", "", id)
	policy := djob.DefaultJobLifecyclePolicy()
	policy.MaxHeldResources = 2
	lifePolicy(h, "t", policy)
	for _, run := range []string{"a", "b", "c"} {
		h.launch("t", "job", run)
	}
	for _, run := range []string{"a", "b"} {
		owner := h.claimJob("t", run, "x")
		h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobComplete, Status: JobFailed}}))
	}
	require.True(t, poolRead(h, id).CanClaim())
	require.Zero(t, lifeUsage(h).Running)
	require.EqualValues(t, 2, lifeUsage(h).HeldResources)
	h.reject(poolClaim(h, "t", "c"), "lifecycle_limit")
	require.EqualValues(t, 2, poolRead(h, id).Epoch)
	require.Len(t, poolRead(h, id).Allocations, 2)
	h.ok(poolClear(id, 2))
	require.EqualValues(t, 1, lifeUsage(h).HeldResources)
	owner := h.claimJob("t", "c", "x")
	require.EqualValues(t, 2, lifeUsage(h).HeldResources)
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobComplete, Status: JobSucceeded, Quiescent: true}}))
	require.EqualValues(t, 1, lifeUsage(h).HeldResources)
	h.ok(poolClear(id, 1))
	require.Zero(t, lifeUsage(h).HeldResources)
	h.ok(poolSpec(id, 1, 1))
	h.launch("t", "job", "exclusive")
	owner = h.claimJob("t", "exclusive", "a")
	r := poolRead(h, id)
	require.Empty(t, r.Allocations)
	require.EqualValues(t, 4, r.Epoch)
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobComplete, Status: JobFailed}}))
	h.reject(poolClear(id, 1), "stale_owner")
	h.ok(poolClear(id, 4))
	require.Zero(t, lifeUsage(h).HeldResources)
	h.ok(poolSpec(id, 2, 2))
	h.launch("t", "job", "reopened")
	h.claimJob("t", "reopened", "x")
	require.EqualValues(t, 5, poolRead(h, id).Allocations[0].Epoch)
}

func TestResourcePoolBoundsAndEpochExhaustion(t *testing.T) {
	h := newChannelHarness(t)
	for _, spec := range []ResourceSpec{
		{ID: "pool", Duplex: "none", Capacity: 0},
		{ID: "pool", Duplex: "none", Capacity: MaxJobResourceCapacity + 1},
		{ID: "pool", Duplex: "none", Capacity: math.MaxUint32},
		{ID: "pool", Duplex: "half", Capacity: 2},
		{ID: "pool", Duplex: "full", Capacity: 2},
		{ID: "pool", Duplex: "none", Capacity: 2, ChannelID: "pool"},
	} {
		h.reject(jc(JobCommand{PutResource: &PutJobResource{Spec: spec}}), "invalid")
	}
	h.ok(poolSpec("pool", 2, 0))
	h.job("t", "group", "job", "", "pool")
	h.launch("t", "job", "last")
	h.launch("t", "job", "next")
	r := poolRead(h, "pool")
	r.Epoch = math.MaxUint64 - 1
	require.NoError(t, h.db.db.Update(func(tx *bbolt.Tx) error {
		return writeRecord(tx, jobResourcesBucket, "pool", r)
	}))
	last := h.claimJob("t", "last", "attempt")
	r = poolRead(h, "pool")
	require.Equal(t, uint64(math.MaxUint64), r.Allocations[0].Epoch)
	require.False(t, r.CanClaim())
	h.reject(poolClaim(h, "t", "next"), "invalid")
	require.Equal(t, r, poolRead(h, "pool"))
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: last, Kind: JobComplete, Status: JobFailed}}))
	h.ok(poolClear("pool", math.MaxUint64))
	h.ok(poolSpec("pool", 3, 1))
	restoreDependencyState(t, h)
	h.reject(poolClaim(h, "t", "next"), "invalid")
	require.Equal(t, uint64(math.MaxUint64), poolRead(h, "pool").Epoch)
	require.Zero(t, lifeUsage(h).HeldResources)
	ready, err := h.db.ListDispatchJobs(nil, 8, nil)
	require.NoError(t, err)
	require.Empty(t, ready.Entries)
}
