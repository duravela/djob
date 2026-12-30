package db

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/commit"
	"github.com/stretchr/testify/require"
	"go.etcd.io/bbolt"
)

func TestResourceMaintenanceIsAnIndependentGate(t *testing.T) {
	h := newChannelHarness(t)
	h.ok(poolSpec("pool", 2, 0))
	h.job("t", "g", "job", "", "pool")
	h.job("other", "g", "job", "", "pool")
	h.launch("t", "job", "a")
	h.launch("other", "job", "b")
	first := h.claimJob("t", "a", "one")
	before := poolRead(h, "pool")
	h.at = h.at.Add(time.Second)
	hold := poolHold("pool", 1, true)
	hold.RequestID, hold.At = "hold-1", h.at
	require.False(t, hold.NeedsAdmission())
	require.True(t, hold.Job.RecoveryWork())
	got := h.ok(hold)
	require.NotNil(t, got.Job.Resource.Maintenance)
	require.Empty(t, got.Job.Resource.Allocations)
	require.Equal(t, before.Allocations, poolRead(h, "pool").Allocations)
	require.Equal(t, got, h.ok(hold))
	audit, err := h.db.GetJobResolution(hold.RequestID)
	require.NoError(t, err)
	require.Equal(t, &JobResolution{RequestID: hold.RequestID, ResourceID: "pool", At: h.at, Actor: "operator", Reason: "service window", MaintenanceOperation: "hold", ResourceRevision: 2}, audit)
	h.reject(poolHold("pool", 1, false), "revision_conflict")
	h.reject(poolHold("pool", 2, true), "invalid")
	h.reject(poolSpec("pool", 4, 2), "resource_busy")
	restoreDependencyState(t, h)
	require.True(t, h.diagnostic("t", "a").Resources[0].Held)
	d := h.diagnostic("other", "b")
	require.Equal(t, []string{"resource_maintenance"}, d.Gates)
	require.Equal(t, JobDiagnosticResource{ID: "pool", Capacity: 2, InUse: 1, Granted: true, Maintenance: true, State: ResourceOwned}, d.Resources[0])
	data, err := json.Marshal(d)
	require.NoError(t, err)
	for _, private := range []string{"service window", "operator", first.OwnerID, "owner_run_id", "owner_tenant_id"} {
		require.NotContains(t, string(data), private)
	}
	h.reject(poolClaim(h, "other", "b"), "resource_busy")
	// The hold cannot fence a previously authorized completion, even one
	// stamped before the hold itself.
	done := jc(JobCommand{Advance: &AdvanceJob{JobOwner: first, Kind: JobComplete, Status: JobSucceeded, Quiescent: true}})
	done.At = before.LastTransition
	h.ok(done)
	r := poolRead(h, "pool")
	require.Empty(t, r.Reservations())
	require.NotNil(t, r.Maintenance)
	require.False(t, r.CanClaim())
	h.ok(poolSpec("pool", 3, 2))
	require.NotNil(t, poolRead(h, "pool").Maintenance)
	h.reject(poolHold("pool", 2, false), "revision_conflict")
	h.at = h.at.Add(time.Second)
	reopen := poolHold("pool", 3, false)
	require.True(t, reopen.NeedsAdmission())
	require.False(t, reopen.Job.RecoveryWork())
	result := h.ok(reopen)
	require.Nil(t, result.Job.Resource.Maintenance)
	audit, err = h.db.GetJobResolution(result.RequestID)
	require.NoError(t, err)
	require.Equal(t, "reopen", audit.MaintenanceOperation)
	require.EqualValues(t, 4, audit.ResourceRevision)
	require.Equal(t, got, h.ok(hold), "replay the old hold receipt without re-closing admission")
	delayed := poolClaim(h, "other", "b")
	delayed.At = hold.At
	h.reject(delayed, "stale_time")
	h.ok(poolClaim(h, "other", "b"))
	require.EqualValues(t, 2, poolRead(h, "pool").Epoch)
}

func TestMaintenanceValidationAndGatewayDrain(t *testing.T) {
	h := newChannelHarness(t)
	legacy := h.setup("bus", "first", "next")
	h.ok(jc(JobCommand{PutResource: &PutJobResource{Spec: ResourceSpec{ID: "bus", ChannelID: "bus", Duplex: "half", Capacity: 1}}}))
	for _, bad := range []SetResourceMaintenance{
		{ResourceID: "bus", ExpectedRevision: 1, Hold: true, Reason: "offline"},
		{ResourceID: "bus", ExpectedRevision: 1, Hold: true, Actor: "op", Reason: " "},
		{ResourceID: "bus", ExpectedRevision: 1, Hold: true, Actor: "op", Reason: strings.Repeat("x", 4097)},
		{ResourceID: " ", ExpectedRevision: 1, Hold: true, Actor: "op", Reason: "offline"},
	} {
		res := h.reject(jc(JobCommand{SetMaintenance: &bad}), "invalid")
		_, err := h.db.GetJobResolution(res.RequestID)
		require.Error(t, err)
	}
	h.ok(claim(legacy, "first", "a1"))
	h.ok(poolHold("bus", 1, true))
	restoreDependencyState(t, h)
	h.ok(StateCommand{Finish: &FinishAttempt{ChannelOwner: legacy, RunID: "first", AttemptID: "a1", ClaimToken: "a1-token", Outcome: AttemptSucceeded, Quiescent: true}})
	h.reject(claim(legacy, "next", "a2"), "channel_busy")
	h.ok(StateCommand{Release: &ReleaseChannel{ChannelOwner: legacy, Quiescent: true}})
	take := StateCommand{Acquire: &AcquireChannel{ChannelID: "bus", OwnerID: "new", ExpectedEpoch: 1, LeaseUntil: h.at.Add(time.Hour)}}
	h.reject(take, "channel_busy")
	h.ok(poolHold("bus", 2, false))
	h.ok(take)
	h.ok(claim(ChannelOwner{ChannelID: "bus", OwnerID: "new", Epoch: 2}, "next", "a2"))
}

func TestPoolVersionBoundaryPreservesReceiptsAndCursors(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	h.launch("t", "job", "old")
	old := poolSpec("pool", 2, 0)
	old.RequestID, old.At, old.JobObservedAt = "historical", h.at, h.at
	applyVersion := func(c StateCommand, version uint32) *ApplyCommandResult {
		return h.db.ApplyEntries([]commit.Entry{logEntry(t, h.index+1, Command{Type: CmdState, Version: version, State: &c})})
	}
	pre := applyVersion(old, JobCallbackCommandVersion)
	require.NoError(t, pre.Error)
	h.index++
	baseline := h.index
	require.Equal(t, "invalid", pre.StateResults[0].Rejection.Code)
	require.Equal(t, "resource requires a canonical ID, duplex mode, and exclusive capacity 1; gateway links must use the channel ID", pre.StateResults[0].Rejection.Message)
	require.Equal(t, JobCapacityCommandVersion, old.CommandVersion())
	require.Equal(t, pre.StateResults[0], h.reject(old, "invalid"))
	check := func() {
		require.NoError(t, h.db.db.View(func(tx *bbolt.Tx) error {
			require.Equal(t, []byte{jobCapacityFormat}, tx.Bucket(metadataBucket).Get(formatKey))
			return nil
		}))
		observeAt(t, h.db, "old", h.index, baseline)
	}
	check()
	old.RequestID = "old-again"
	post := applyVersion(old, JobCallbackCommandVersion)
	require.NoError(t, post.Error)
	h.index++
	require.Equal(t, pre.StateResults[0].Rejection, post.StateResults[0].Rejection)
	h.ok(poolSpec("pool", 2, 0))
	bad := poolHold("pool", 1, true)
	bad.RequestID, bad.At = "forged", h.at
	require.ErrorContains(t, applyVersion(bad, JobCallbackCommandVersion).Error, "requires version 32")
	require.Equal(t, h.index, h.db.LastAppliedIndex())
	require.Nil(t, poolRead(h, "pool").Maintenance)
	h.ok(bad)
	restoreDependencyState(t, h)
	check()
	require.NotNil(t, poolRead(h, "pool").Maintenance)
}

func TestPoolDiagnosticsDistinguishPartialAndFullBlocks(t *testing.T) {
	h := newChannelHarness(t)
	h.ok(poolSpec("pool", 2, 0))
	for _, tenant := range []string{"tenant", "peer"} {
		h.job(tenant, "group", "job", "", "pool")
		h.launch(tenant, "job", "same")
	}
	h.launch("tenant", "job", "next")
	peer := h.claimJob("peer", "same", "other-attempt")
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: peer, Kind: JobComplete, Status: JobUnknown, Quiescent: true}}))
	row := h.diagnostic("tenant", "same")
	require.Equal(t, []string{"ready"}, row.Gates)
	require.Equal(t, JobDiagnosticResource{ID: "pool", State: ResourceBlocked, Granted: true, Capacity: 2, InUse: 1, Blocked: 1}, row.Resources[0])
	require.Contains(t, h.diagnostic("peer", "same").Gates, "resource_blocked")
	h.claimJob("tenant", "same", "one")
	require.True(t, h.diagnostic("tenant", "same").Resources[0].Held)
	full := h.diagnostic("tenant", "next")
	require.Equal(t, []string{"resource_blocked"}, full.Gates)
	require.EqualValues(t, 2, full.Resources[0].InUse)
	require.EqualValues(t, 1, full.Resources[0].Blocked)
	h.ok(poolClear("pool", 1))
	require.Equal(t, []string{"ready"}, h.diagnostic("tenant", "next").Gates)
	require.True(t, h.diagnostic("tenant", "same").Resources[0].Held)
}
