package db

import (
	"fmt"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/commit"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/stretchr/testify/require"
	"go.etcd.io/bbolt"
)

func TestRecoveryGrantAdmission(t *testing.T) {
	for _, n := range []uint64{20 << 10, (24 << 10) - 1, 24 << 10, (24 << 10) + 1} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			h := newChannelHarness(t)
			h.job("t", "", "job", "")
			p := djob.DefaultJobLifecyclePolicy()
			p.MaxHistoryBytes = n
			lifePolicy(h, "t", p)
			start := lifeLaunch("r")
			start.RequestID = "start"
			start.At = h.at
			if n > 24<<10 {
				h.ok(start)
				h.claimJob("t", "r", "a")
				run, err := h.db.GetJobRun("t", "r")
				require.NoError(t, err)
				require.False(t, run.Lifecycle.Elapsed)
				require.EqualValues(t, 24<<10, run.Lifecycle.HistoryBytes)
				return
			}
			denial := h.reject(start, "lifecycle_limit")
			require.Zero(t, h.usage("t").StoredRuns)
			require.Zero(t, lifeUsage(h).HistoryBytes)
			p.MaxHistoryBytes = 1 << 20
			lifePolicy(h, "t", p)
			restoreDependencyState(t, h)
			require.Equal(t, denial, h.reject(start, "lifecycle_limit"))
			start.RequestID = "reconsider"
			h.ok(start)
			h.claimJob("t", "r", "a")
		})
	}
}

func TestRecoveryTenantPressureDoesNotExpirePinnedGrant(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	p := djob.DefaultJobLifecyclePolicy()
	p.MaxTenantHistoryBytes = 20 << 10
	lifePolicy(h, "t", p)
	original := h.ok(lifeLaunch("r")).Job.Run
	page, err := h.db.ListDispatchJobs(nil, 1, nil)
	require.NoError(t, err)
	require.Empty(t, page.Entries)
	require.False(t, original.Lifecycle.Elapsed)
	p.MaxTenantHistoryBytes = 1 << 20
	lifePolicy(h, "t", p)
	page, err = h.db.ListDispatchJobs(nil, 1, nil)
	require.NoError(t, err)
	require.Len(t, page.Entries, 1)
	h.claimJob("t", "r", "a")
}

func TestRecoveryGrantBatchAndPausedAdmission(t *testing.T) {
	h := newChannelHarness(t)
	trigger := h.trigger("t", "batch", 4)
	h.job("t", "", "job", "")
	p := djob.DefaultJobLifecyclePolicy()
	p.MaxHistoryBytes = 16 << 10
	lifePolicy(h, "t", p)
	h.at = h.at.Add(2 * time.Second)
	capacity, err := h.db.JobTriggerCapacity("t", "batch")
	require.NoError(t, err)
	require.Zero(t, capacity)
	h.reject(jc(triggerPlan(t, *trigger, h.at)), "lifecycle_limit")
	require.Zero(t, h.usage("t").StoredRuns)
	p.MaxHistoryBytes = 32 << 10
	lifePolicy(h, "t", p)
	launch := jc(JobCommand{Control: &ControlJob{TenantID: "t", RunID: "paused", Actor: "alice", Change: djob.JobControlChange{Launch: &djob.ControlledLaunch{DefinitionID: "job", DefinitionRevision: 1, Paused: true}}}})
	h.reject(launch, "lifecycle_limit")
	p.MaxHistoryBytes++
	lifePolicy(h, "t", p)
	require.Equal(t, JobPaused, h.ok(launch).Job.Run.Status)
}

func TestRecoveryExpiryCauseAndCounts(t *testing.T) {
	for _, cause := range []string{"idle", "lifetime", "pause", "resource_hold", "attempts", "history", "claim_budget", "tenant_history"} {
		t.Run(cause, func(t *testing.T) {
			h := newChannelHarness(t)
			h.job("t", "g", "job", "driver", "slot")
			p := djob.DefaultJobLifecyclePolicy()
			switch cause {
			case "idle":
				p.MaxIdleTime = time.Minute
			case "lifetime":
				p.MaxLifetime = time.Minute
				p.MaxIdleTime = time.Minute
			case "pause":
				p.MaxPauseTime = time.Minute
			case "resource_hold":
				p.MaxResourceHoldTime = time.Minute
			case "attempts":
				p.MaxAttempts = 1
			case "history":
				p.MaxHistoryBytes = 32 << 10
			case "claim_budget":
				p.MaxHistoryBytes = 48 << 10
			case "tenant_history":
				p.MaxTenantHistoryBytes = 32 << 10
			}
			lifePolicy(h, "t", p)
			run := h.ok(lifeLaunch("r")).Job.Run
			if cause == "pause" {
				run = h.ok(jc(JobCommand{Control: &ControlJob{TenantID: "t", RunID: "r", Actor: "alice", Change: djob.JobControlChange{Pause: true}}})).Job.Run
			} else if cause != "idle" && cause != "lifetime" {
				owner := h.claimJob("t", "r", "a")
				h.at = h.at.Add(time.Second)
				if cause == "attempts" || cause == "claim_budget" {
					run = h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobWait, WakeAt: h.at.Add(time.Second), ReleaseOnWait: true, Quiescent: true}})).Job.Run
					if cause == "claim_budget" {
						h.at = run.WakeAt
						run = h.ok(jc(JobCommand{Wake: &WakeJob{TenantID: "t", RunID: "r", WakeAt: h.at}})).Job.Run
					}
				} else {
					run = h.ok(jc(JobCommand{Renew: &RenewJob{JobOwner: owner, LeaseUntil: h.at.Add(time.Minute)}})).Job.Run
				}
			}
			h.at = run.Lifecycle.Deadline
			cmd := lifeExpiry(run)
			cmd.RequestID = "expire"
			cmd.At = h.at
			stopped := h.ok(cmd)
			require.Equal(t, cause, stopped.Job.Run.Lifecycle.ExpiryCause)
			restoreDependencyState(t, h)
			require.Equal(t, stopped, h.ok(cmd))
			cmd.RequestID = "other"
			h.reject(cmd, "not_due")
			stats, err := h.db.StateInventory(t.Context(), 1)
			require.NoError(t, err)
			counts := map[string]uint64{}
			for i, name := range JobExpiryCauses() {
				counts[name] = stats.Expiries[i]
			}
			require.EqualValues(t, 1, counts[cause])
			delete(counts, cause)
			for _, n := range counts {
				require.Zero(t, n)
			}
		})
	}
}

func TestRecoveryLegacyGrantReplayAndUpgrade(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	legacy := func(c StateCommand, id string) StateResult {
		c.At, c.JobObservedAt, c.RequestID = h.at, h.at, id
		h.index++
		r := h.db.ApplyEntries([]commit.Entry{logEntry(t, h.index, Command{Type: CmdState, Version: 28, State: &c})})
		require.NoError(t, r.Error)
		require.Len(t, r.StateResults, 1)
		require.NoError(t, r.StateResults[0].Err())
		return r.StateResults[0]
	}
	p := djob.DefaultJobLifecyclePolicy()
	p.MaxHistoryBytes = 20 << 10
	legacy(lifeChange("t", "", djob.JobLifecycleChange{Policy: &p}), "policy")
	accepted := legacy(lifeLaunch("legacy"), "launch")
	require.False(t, accepted.Job.Run.Lifecycle.Elapsed)
	restoreDependencyState(t, h)
	current := lifeLaunch("legacy")
	current.At, current.JobObservedAt, current.RequestID = h.at, h.at.Add(time.Second), "launch"
	require.Equal(t, accepted, h.ok(current))
	require.NoError(t, h.db.db.View(func(tx *bbolt.Tx) error {
		require.Equal(t, []byte{22}, tx.Bucket(metadataBucket).Get(formatKey))
		return nil
	}))
	h.reject(lifeLaunch("new"), "lifecycle_limit")
	page, err := h.db.ListUnfundedJobClaims(nil, 1)
	require.NoError(t, err)
	require.Len(t, page.Runs, 1)
	sweep := lifeExpiry(&page.Runs[0])
	h.reject(sweep, "not_due")
	sweep.Job.ExpireLifecycle.CheckClaimBudget = true
	sweep.Job.ExpireLifecycle.ExpectedRevision++
	h.reject(sweep, "not_due")
	sweep.Job.ExpireLifecycle.ExpectedRevision--
	stopped := h.ok(sweep).Job.Run
	require.Equal(t, JobCancelled, stopped.Status)
	require.Equal(t, "claim_budget", stopped.Lifecycle.ExpiryCause)
	require.Zero(t, lifeUsage(h).Pending)
	restoreDependencyState(t, h)
	h.reject(sweep, "not_due")
	bad := jc(JobCommand{CompleteAction: &CompleteJobAction{SessionLost: true}})
	bad.RequestID, bad.At = "lost", h.at
	r := h.db.ApplyEntries([]commit.Entry{logEntry(t, h.index+1, Command{Type: CmdState, Version: 28, State: &bad})})
	require.ErrorContains(t, r.Error, "requires version 29")
	require.Equal(t, h.index, h.db.LastAppliedIndex())
}

func TestRecoveryDispatchSkipsGatewayAndBlockedResources(t *testing.T) {
	h := newChannelHarness(t)
	h.ok(StateCommand{Configure: &ConfigureChannel{ID: "bus", GatewayID: "bus", Protocol: "fake", Endpoint: "test:502"}})
	h.ok(jc(JobCommand{PutResource: &PutJobResource{Spec: ResourceSpec{ID: "bus", ChannelID: "bus", Capacity: 1, Duplex: "half"}}}))
	h.job("t", "group", "job", "driver", "bus")
	h.job("t", "", "cpu", "")
	lifePolicy(h, "t", djob.DefaultJobLifecyclePolicy())
	h.launch("t", "job", "a")
	h.launch("t", "cpu", "b")
	h.ok(StateCommand{Acquire: &AcquireChannel{ChannelID: "bus", OwnerID: "other", LeaseUntil: h.at.Add(time.Minute)}})
	page, err := h.db.ListDispatchJobs(nil, 1, nil)
	require.NoError(t, err)
	require.Empty(t, page.Entries)
	require.NotEmpty(t, page.NextCursor)
	page, err = h.db.ListDispatchJobs(page.NextCursor, 1, nil)
	require.NoError(t, err)
	require.Len(t, page.Entries, 1)
	require.Equal(t, "b", page.Entries[0].Record.Run.ID)
	h.ok(StateCommand{Release: &ReleaseChannel{ChannelOwner: ChannelOwner{ChannelID: "bus", OwnerID: "other", Epoch: 1}, Quiescent: true}})
	owner := h.claimJob("t", "a", "claim")
	h.launch("t", "job", "c")
	h.at = h.at.Add(time.Minute)
	h.ok(jc(JobCommand{Expire: &ExpireJob{JobOwner: owner, LeaseUntil: h.at}}))
	restoreDependencyState(t, h)
	page, err = h.db.ListDispatchJobs(nil, 10, nil)
	require.NoError(t, err)
	require.Len(t, page.Entries, 1)
	require.Equal(t, "b", page.Entries[0].Record.Run.ID)
}

func TestRecoveryRejectsPrematureClaimBudgetSweep(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	p := djob.DefaultJobLifecyclePolicy()
	p.MaxTenantHistoryBytes = 20 << 10
	lifePolicy(h, "t", p)
	run := h.ok(lifeLaunch("r")).Job.Run
	c := lifeExpiry(run)
	c.Job.ExpireLifecycle.CheckClaimBudget = true
	h.reject(c, "not_due")
	page, err := h.db.ListUnfundedJobClaims(nil, 1)
	require.NoError(t, err)
	require.Empty(t, page.Runs)
	require.EqualValues(t, 1, lifeUsage(h).Pending)
}
