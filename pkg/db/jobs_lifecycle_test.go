package db

import (
	"testing"
	"time"

	"github.com/duravela/djob/pkg/commit"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/stretchr/testify/require"
	"go.etcd.io/bbolt"
)

func lifeChange(tenant, id string, v djob.JobLifecycleChange) StateCommand {
	v.Reason = "operator decision"
	return jc(JobCommand{Lifecycle: &LifecycleJob{TenantID: tenant, RunID: id, Actor: "operator", Change: v}})
}
func lifePolicy(h *channelHarness, tenant string, p djob.JobLifecyclePolicy) {
	h.t.Helper()
	before, err := h.db.GetJobLifecyclePolicy(tenant)
	require.NoError(h.t, err)
	h.ok(lifeChange(tenant, "", djob.JobLifecycleChange{ExpectedRevision: before.Revision, Policy: &p}))
}
func lifeUsage(h *channelHarness) djob.JobLifecycleUsage {
	h.t.Helper()
	u, err := h.db.GetJobLifecycleUsage("t")
	require.NoError(h.t, err)
	return *u
}
func lifeExpiry(run *JobRun) StateCommand {
	return jc(JobCommand{ExpireLifecycle: &ExpireJobLifecycle{
		TenantID: run.TenantID, RunID: run.ID, ExpectedRevision: run.Lifecycle.Revision, Deadline: run.Lifecycle.Deadline,
	}})
}
func lifeLaunch(id string) StateCommand {
	return jc(JobCommand{Launch: &LaunchJob{TenantID: "t", RunID: id, DefinitionID: "job", DefinitionRevision: 1}})
}

func TestLifecycleVersionClockAndAdoption(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	old := h.launch("t", "job", "old")
	require.Nil(t, old.Lifecycle)
	start := lifeLaunch("r")
	start.At = h.at.Add(-time.Hour)
	start.RequestID = "stable"
	stamped := start
	stamped.JobObservedAt = h.at
	require.Equal(t, JobCommandVersion, start.CommandVersion())
	require.Equal(t, JobCoordinationCommandVersion, stamped.CommandVersion())
	before, _ := start.Fingerprint()
	after, _ := stamped.Fingerprint()
	require.Equal(t, before, after)
	result := h.db.ApplyEntries([]commit.Entry{logEntry(t, h.index+1, Command{Type: CmdState, Version: 27, State: &stamped})})
	require.ErrorContains(t, result.Error, "requires version 28")
	require.Equal(t, h.index, h.db.LastAppliedIndex())
	// Replay the v28 envelope as it was written, before the current retry.
	h.index++
	result = h.db.ApplyEntries([]commit.Entry{logEntry(t, h.index, Command{Type: CmdState, Version: JobLifecycleCommandVersion, State: &stamped})})
	require.NoError(t, result.Error)
	require.Len(t, result.StateResults, 1)
	accepted := result.StateResults[0]
	require.NoError(t, accepted.Err())
	l := accepted.Job.Run.Lifecycle
	require.NotNil(t, l)
	require.Equal(t, "finite", l.Policy.Class)
	require.True(t, h.at.Equal(l.StartedAt))
	require.True(t, h.at.Add(24*time.Hour).Equal(l.ExpiresAt))
	require.NoError(t, h.db.db.View(func(tx *bbolt.Tx) error {
		require.Equal(t, []byte{21}, tx.Bucket(metadataBucket).Get(formatKey))
		return nil
	}))
	restoreDependencyState(t, h)
	stamped.JobObservedAt = h.at.Add(7 * time.Hour)
	require.Equal(t, accepted, h.ok(stamped))
	unchanged, err := h.db.GetJobRun("t", "old")
	require.NoError(t, err)
	require.Nil(t, unchanged.Lifecycle)
	adopt := lifeChange("t", "old", djob.JobLifecycleChange{Adopt: true})
	require.NotNil(t, h.ok(adopt).Job.Run.Lifecycle)
	h.reject(adopt, "revision_conflict")
	require.EqualValues(t, 2, lifeUsage(h).Pending)
	// A backdated command cannot reclaim authority after its grant expired.
	c := jc(JobCommand{Claim: &ClaimJob{JobOwner: JobOwner{TenantID: "t", RunID: "r", AttemptID: "a", OwnerID: "w"}, LeaseUntil: h.at.Add(time.Minute)}})
	c.JobObservedAt = l.Deadline
	h.reject(c, "lifecycle_expired")
	require.Zero(t, lifeUsage(h).Running)
}

func TestLifecycleFiniteRenewableAndContinuousWindows(t *testing.T) {
	for _, class := range []string{"finite", "renewable", "continuous"} {
		t.Run(class, func(t *testing.T) {
			h := newChannelHarness(t)
			h.job("t", "", "job", "")
			h.job("t", "", "other", "")
			p := djob.DefaultJobLifecyclePolicy()
			p.Class, p.MaxLifetime = class, time.Minute
			if class != "finite" {
				p.GrantDefinitionID = "job"
			}
			lifePolicy(h, "t", p)
			first := h.launch("t", "job", "r")
			require.Equal(t, "finite", h.launch("t", "other", "independent").Lifecycle.Policy.Class)
			extend := func(rev uint64, d time.Duration) StateCommand {
				return lifeChange("t", "r", djob.JobLifecycleChange{ExpectedRevision: rev, Extend: d})
			}
			if class == "finite" {
				h.reject(extend(1, time.Second), "resource_denied")
				h.at = first.Lifecycle.Deadline
				require.Equal(t, JobCancelled, h.ok(lifeExpiry(first)).Job.Run.Status)
				return
			}
			h.reject(extend(1, time.Second), "lifecycle_limit")
			h.at = h.at.Add(45 * time.Second)
			one := extend(1, 45*time.Second)
			one.At, one.RequestID = h.at, "extend"
			res := h.ok(one)
			restoreDependencyState(t, h)
			require.Equal(t, res, h.ok(one))
			h.reject(extend(1, time.Second), "revision_conflict")
			h.at = h.at.Add(40 * time.Second)
			h.reject(lifeExpiry(first), "not_due")
			var final *JobRun
			if class == "renewable" {
				h.reject(extend(2, 20*time.Second), "lifecycle_limit")
				final = h.ok(extend(2, 15*time.Second)).Job.Run
			} else {
				final = h.ok(extend(2, 40*time.Second)).Job.Run
			}
			require.EqualValues(t, 3, final.Lifecycle.Revision)
			require.Equal(t, first.Lifecycle.LastProgress, final.Lifecycle.LastProgress)
			require.True(t, final.Lifecycle.ExpiresAt.After(first.Lifecycle.ExpiresAt))
			h.at = final.Lifecycle.Deadline
			h.reject(extend(3, time.Second), "lifecycle_expired")
			require.True(t, h.ok(lifeExpiry(final)).Job.Run.Lifecycle.Stopped)
			require.EqualValues(t, 1, lifeUsage(h).Pending, "the independent run still awaits its own expiry")
		})
	}
}

func TestLifecycleElapsedIdleCannotBeRevivedByLateResult(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "binding")
	p := djob.DefaultJobLifecyclePolicy()
	p.MaxIdleTime = 10 * time.Second
	lifePolicy(h, "t", p)
	run := h.launch("t", "job", "r")
	owner := h.claimJob("t", "r", "a")
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobDoAction, Operation: "submit"}}))
	h.at = h.at.Add(5 * time.Second)
	h.ok(jc(JobCommand{Renew: &RenewJob{JobOwner: owner, LeaseUntil: h.at.Add(time.Minute)}}))
	h.ok(jc(JobCommand{Signal: &SignalJob{TenantID: "t", RunID: "r", EventID: "x", Key: "unused"}}))
	h.at = run.Lifecycle.Deadline
	outcome := h.ok(jc(JobCommand{CompleteAction: &CompleteJobAction{JobOwner: owner, Sequence: 1, Status: EffectSucceeded, Result: []byte("accepted")}})).Job.Run
	require.Equal(t, run.Lifecycle.Deadline, outcome.Lifecycle.Deadline)
	require.True(t, outcome.Lifecycle.Elapsed)
	require.Equal(t, run.Lifecycle.LastProgress, outcome.Lifecycle.LastProgress)
	stale := jc(JobCommand{Signal: &SignalJob{TenantID: "t", RunID: "r", EventID: "early", Key: "unused"}})
	stale.JobObservedAt = h.at.Add(-time.Second)
	h.reject(stale, "lifecycle_expired")
	h.reject(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, ExpectedStep: 1, Kind: JobDoAction, Operation: "again"}}), "lifecycle_expired")
	h.reject(jc(JobCommand{Renew: &RenewJob{JobOwner: owner, LeaseUntil: h.at.Add(time.Minute)}}), "lifecycle_expired")
	stopped := h.ok(lifeExpiry(run)).Job.Run
	require.True(t, stopped.CancelRequested)
	require.Equal(t, owner.OwnerID, stopped.OwnerID)
	ended := h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, ExpectedStep: 1, Kind: JobComplete, Status: JobCancelled, Quiescent: true}})).Job.Run
	require.Equal(t, JobUnknown, ended.Status)
	require.EqualValues(t, 1, lifeUsage(h).Pending)
	a, err := h.db.GetJobAction("t", "r", 1)
	require.NoError(t, err)
	require.Equal(t, []byte("accepted"), a.Result)
}

func TestLifecycleExpiryWinsSettlementRace(t *testing.T) {
	for _, settlement := range []string{"cancel", "completion", "lease expiry", "yield"} {
		t.Run(settlement, func(t *testing.T) {
			h := newChannelHarness(t)
			h.job("t", "", "job", "binding")
			p := djob.DefaultJobLifecyclePolicy()
			p.MaxLifetime = time.Second
			lifePolicy(h, "t", p)
			run := h.launch("t", "job", "r")
			owner := h.claimJob("t", "r", "first")
			h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobDoAction, Operation: "submit"}}))
			authorized := h.ok(jc(JobCommand{CompleteAction: &CompleteJobAction{JobOwner: owner, Sequence: 1, Status: EffectSucceeded}})).Job.Run
			if settlement == "cancel" {
				h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, ExpectedStep: 1, Kind: JobWait, WaitKey: "again", ReleaseOnWait: true, Quiescent: true}}))
			}
			h.at = run.Lifecycle.Deadline
			var cmd JobCommand
			switch settlement {
			case "cancel":
				cmd.Cancel = &CancelJob{TenantID: "t", RunID: "r", Reason: "timeout"}
			case "completion":
				cmd.Advance = &AdvanceJob{JobOwner: owner, ExpectedStep: 1, Kind: JobComplete, Status: JobSucceeded, Quiescent: true}
			case "lease expiry":
				h.at = authorized.LeaseUntil
				cmd.Expire = &ExpireJob{JobOwner: owner, LeaseUntil: authorized.LeaseUntil}
			case "yield":
				cmd.Yield = &YieldJob{JobOwner: owner}
			}
			final := h.ok(jc(cmd)).Job.Run
			require.True(t, final.Lifecycle.Stopped)
			require.Equal(t, "lifetime", final.Lifecycle.ExpiryCause)
			require.Equal(t, JobUnknown, final.Status)
			require.Empty(t, final.OwnerID)
			require.EqualValues(t, 1, lifeUsage(h).Pending)
			h.reject(lifeExpiry(run), "not_due")
			restoreDependencyState(t, h)
			require.Equal(t, JobUnknown, dependencyView(t, h, "r").Run.Status)
		})
	}
}

func TestLifecycleWorkBudgetsAcrossReleaseAndRestore(t *testing.T) {
	for _, limit := range []string{"attempts", "actions", "steps", "tenant actions"} {
		t.Run(limit, func(t *testing.T) {
			h := newChannelHarness(t)
			h.job("t", "", "job", "binding")
			p := djob.DefaultJobLifecyclePolicy()
			switch limit {
			case "attempts":
				p.MaxAttempts = 1
			case "actions":
				p.MaxActions = 1
			case "tenant actions":
				p.MaxTenantActions = 1
			case "steps":
				p.MaxSteps = 2
			}
			lifePolicy(h, "t", p)
			h.launch("t", "job", "r")
			owner := h.claimJob("t", "r", "first")
			h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobDoAction, Operation: "first"}}))
			h.ok(jc(JobCommand{CompleteAction: &CompleteJobAction{JobOwner: owner, Sequence: 1, Status: EffectSucceeded}}))
			wait := h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, ExpectedStep: 1, Kind: JobWait, WaitKey: "again", ReleaseOnWait: true, Quiescent: true}})).Job.Run
			restoreDependencyState(t, h)
			if limit == "attempts" {
				require.Equal(t, JobUnknown, h.ok(lifeExpiry(wait)).Job.Run.Status)
				require.Zero(t, lifeUsage(h).Running)
				return
			}
			h.ok(jc(JobCommand{Signal: &SignalJob{TenantID: "t", RunID: "r", EventID: "two", Key: "again"}}))
			owner = h.claimJob("t", "r", "second")
			before := lifeUsage(h)
			h.reject(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, ExpectedStep: 2, EventID: "two", Kind: JobDoAction, Operation: "second"}}), "lifecycle_limit")
			require.Equal(t, before, lifeUsage(h))
			require.Equal(t, "two", dependencyView(t, h, "r").Event.ID)
			_, err := h.db.GetJobAction("t", "r", 2)
			require.Error(t, err)
			h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, ExpectedStep: 2, Kind: JobComplete, Status: JobUnknown, Quiescent: true}}))
		})
	}
}

func TestLifecycleTreeLimitIsCumulativeAndTenantScoped(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	p := djob.DefaultJobLifecyclePolicy()
	p.Class, p.GrantDefinitionID = "continuous", "job"
	p.MaxDescendants = 2
	p.MaxLifetime = time.Minute
	lifePolicy(h, "t", p)
	root := h.launch("t", "job", "root")
	spawn := func(parent, child string) StateCommand {
		return dependencyChange(parent, djob.JobControlChange{Dependency: &djob.DependencyRequest{DefinitionID: "job", DefinitionRevision: 1, RunID: child}})
	}
	h.at = h.at.Add(time.Second)
	h.ok(spawn("root", "child"))
	h.ok(spawn("child", "grandchild"))
	restoreDependencyState(t, h)
	leaf := dependencyView(t, h, "grandchild").Run
	require.Equal(t, "root", leaf.Lifecycle.RootID)
	require.Equal(t, "continuous", root.Lifecycle.Policy.Class)
	require.Equal(t, "finite", leaf.Lifecycle.Policy.Class)
	require.Empty(t, leaf.Lifecycle.Policy.GrantDefinitionID)
	h.reject(lifeChange("t", "grandchild", djob.JobLifecycleChange{ExpectedRevision: 1, Extend: time.Second}), "resource_denied")
	require.Equal(t, root.Lifecycle.ExpiresAt, leaf.Lifecycle.ExpiresAt)
	before := lifeUsage(h)
	h.reject(spawn("grandchild", "too-many"), "lifecycle_limit")
	require.Nil(t, dependencyView(t, h, "grandchild").Run.Dependency)
	_, err := h.db.GetJobRun("t", "too-many")
	require.Error(t, err)
	require.Equal(t, before, lifeUsage(h))
	h.launch("t", "job", "independent")
	h.ok(spawn("independent", "different"))
}

func TestLifecycleBlockedResourceStillCountsUntilEpochResolution(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "group-a", "job", "binding", "slot-a")
	h.job("t", "group-b", "other", "binding-b", "slot-b")
	p := djob.DefaultJobLifecyclePolicy()
	p.MaxHeldResources, p.MaxResourceHoldTime = 1, 10*time.Second
	lifePolicy(h, "t", p)
	h.launch("t", "job", "r")
	h.launch("t", "other", "other")
	owner := h.claimJob("t", "r", "owner")
	run := dependencyView(t, h, "r").Run
	require.Equal(t, h.at.Add(p.MaxResourceHoldTime), run.Lifecycle.Deadline)
	claim := func() StateCommand {
		return jc(JobCommand{Claim: &ClaimJob{JobOwner: JobOwner{TenantID: "t", RunID: "other", AttemptID: "second", OwnerID: "w"}, LeaseUntil: h.at.Add(time.Minute)}})
	}
	h.reject(claim(), "lifecycle_limit")
	h.at = run.Lifecycle.Deadline
	h.ok(lifeExpiry(run))
	h.at = run.LeaseUntil
	h.ok(jc(JobCommand{Expire: &ExpireJob{JobOwner: owner, LeaseUntil: run.LeaseUntil}}))
	restoreDependencyState(t, h)
	require.Zero(t, lifeUsage(h).Running)
	require.EqualValues(t, 1, lifeUsage(h).HeldResources)
	h.reject(claim(), "lifecycle_limit")
	page, err := h.db.ListDispatchJobs(nil, 10, nil)
	require.NoError(t, err)
	require.Empty(t, page.Entries)
	res, err := h.db.GetJobResource("slot-a")
	require.NoError(t, err)
	require.Equal(t, ResourceBlocked, res.State)
	resolve := &ResolveJobResource{ResourceID: "slot-a", Epoch: res.Epoch + 1, Actor: "op", Reason: "verified stopped", Quiescent: true}
	h.reject(jc(JobCommand{ResolveResource: resolve}), "stale_owner")
	require.EqualValues(t, 1, lifeUsage(h).HeldResources)
	resolve.Epoch = res.Epoch
	h.ok(jc(JobCommand{ResolveResource: resolve}))
	require.Zero(t, lifeUsage(h).HeldResources)
	h.ok(claim())
}

func TestLifecycleHistoryDrainsOnlyAfterFullCleanup(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "binding")
	p := djob.DefaultJobLifecyclePolicy()
	p.MaxTenantActions = 1
	lifePolicy(h, "t", p)
	h.launch("t", "job", "r")
	claim := h.claimJob("t", "r", "a")
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: claim, Kind: JobDoAction, Operation: "submit"}}))
	before := lifeUsage(h)
	p.MaxTenantHistoryBytes = before.HistoryBytes
	lifePolicy(h, "t", p)
	// Result recording and terminalization must drain through a full quota.
	h.ok(jc(JobCommand{CompleteAction: &CompleteJobAction{JobOwner: claim, Sequence: 1, Status: EffectSucceeded, Result: make([]byte, 1024)}}))
	terminal := h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: claim, ExpectedStep: 1, Kind: JobComplete, Status: JobSucceeded, Quiescent: true}})).Job.Run
	require.Equal(t, JobUnknown, terminal.Status)
	terminal = h.ok(jc(JobCommand{Resolve: &ResolveJob{TenantID: "t", RunID: "r", ExpectedStep: terminal.Step, Actor: "op", Reason: "confirmed result", Status: JobSucceeded}})).Job.Run
	used := lifeUsage(h)
	require.Greater(t, used.HistoryBytes, before.HistoryBytes)
	require.EqualValues(t, 1, used.Actions)
	h.reject(lifeLaunch("next"), "lifecycle_limit")
	require.Equal(t, JobSucceeded, h.ok(jc(JobCommand{Cancel: &CancelJob{TenantID: "t", RunID: "r"}})).Job.Run.Status)
	require.Equal(t, used, lifeUsage(h))
	h.ok(jc(purge("t", "r", terminal.Step, h.at, MaxJobPurgeBatch)))
	require.Equal(t, used, lifeUsage(h))
	first := h.ok(jc(compactReceipts("t", "r", terminal.Step, 1))).Job.ReceiptCompaction
	require.False(t, first.Complete)
	restoreDependencyState(t, h)
	require.Equal(t, used, lifeUsage(h))
	last := h.ok(jc(compactReceipts("t", "r", terminal.Step, 128))).Job.ReceiptCompaction
	require.True(t, last.Complete)
	require.Equal(t, djob.JobLifecycleUsage{TenantID: "t"}, lifeUsage(h))
	h.ok(lifeLaunch("next"))
	h.reject(lifeLaunch("r"), "gone")
}

func TestLifecycleHistoryCountsRenewalsAndDuplicateEnvelopes(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	p := djob.DefaultJobLifecyclePolicy()
	p.MaxHistoryBytes = 36 << 10
	lifePolicy(h, "t", p)
	h.launch("t", "job", "r")
	owner := h.claimJob("t", "r", "a")
	baseline := lifeUsage(h)
	signal := jc(JobCommand{Signal: &SignalJob{TenantID: "t", RunID: "r", EventID: "x", Key: "unused"}})
	signal.RequestID = "one"
	accepted := h.ok(signal)
	after := lifeUsage(h)
	require.Greater(t, after.HistoryBytes, baseline.HistoryBytes)
	require.Equal(t, accepted, h.ok(signal))
	require.Equal(t, after, lifeUsage(h))
	signal.RequestID = "two"
	ack := h.ok(signal)
	require.Equal(t, accepted.Job.Event.ID, ack.Job.Event.ID)
	require.Equal(t, ack, h.ok(signal))
	require.Equal(t, after, lifeUsage(h))
	h.reject(jc(JobCommand{Signal: &SignalJob{TenantID: "t", RunID: "r", EventID: "x", Key: "different"}}), "event_conflict")
	h.reject(jc(JobCommand{Signal: &SignalJob{TenantID: "t", RunID: "r", EventID: "new", Key: "unused"}}), "lifecycle_limit")
	require.Equal(t, after, lifeUsage(h))
	h.at = h.at.Add(time.Second)
	renewed := h.ok(jc(JobCommand{Renew: &RenewJob{JobOwner: owner, LeaseUntil: h.at.Add(time.Minute)}})).Job.Run
	require.True(t, renewed.Lifecycle.Deadline.Equal(h.at))
	h.reject(jc(JobCommand{Renew: &RenewJob{JobOwner: owner, LeaseUntil: h.at.Add(time.Minute)}}), "lifecycle_expired")
	h.ok(lifeExpiry(renewed))
	signal.RequestID = "three"
	require.Equal(t, ack.Job.Event.ID, h.ok(signal).Job.Event.ID)
	require.Equal(t, JobCancelled, h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobComplete, Status: JobCancelled, Quiescent: true}})).Job.Run.Status)
}

func TestLifecycleScheduledAndTriggeredAdmissionIsAtomic(t *testing.T) {
	h := newChannelHarness(t)
	trigger := h.trigger("t", "batch", 4)
	d := trigger.JobTriggerDefinition
	d.Timing.MissedPolicy, d.Timing.CatchUpLimit = MissedReplay, 2
	trigger = h.ok(jc(JobCommand{PutTrigger: &PutJobTrigger{Definition: d, ExpectedRevision: 1, NextAt: h.at.Add(time.Second)}})).Job.Trigger
	p := djob.DefaultJobLifecyclePolicy()
	p.MaxPending = 1
	lifePolicy(h, "t", p)
	h.at = h.at.Add(2 * time.Second)
	plan := triggerPlan(t, *trigger, h.at)
	h.reject(jc(plan), "lifecycle_limit")
	require.Zero(t, lifeUsage(h).Pending)
	require.Zero(t, h.usage("t").StoredRuns)
	p.MaxPending = 3
	lifePolicy(h, "t", p)
	require.Equal(t, 2, h.ok(jc(plan)).Job.Created)
	h.eventTrigger("t", "sensor", "source", 2)
	a := h.ok(jc(activation("t", "sensor", "source", "one", h.at))).Job.Activation
	require.NotNil(t, dependencyView(t, h, a.RunID).Run.Lifecycle)
	h.reject(jc(activation("t", "sensor", "source", "two", h.at)), "lifecycle_limit")
	capacity, err := h.db.JobTriggerCapacity("t", "sensor")
	require.NoError(t, err)
	require.Zero(t, capacity)
	p.MaxTenantHistoryBytes = 1
	lifePolicy(h, "t", p)
	before := lifeUsage(h)
	redelivery := jc(activation("t", "sensor", "source", "one", h.at))
	redelivery.RequestID = "duplicate"
	replay := h.ok(redelivery)
	require.Equal(t, a.RunID, replay.Job.Activation.RunID)
	require.Empty(t, replay.Job.Activation.Data)
	require.Equal(t, before, lifeUsage(h))
	restoreDependencyState(t, h)
	require.Equal(t, replay, h.ok(redelivery))
	restoreDependencyState(t, h)
	due, err := h.db.ListDueJobLifecycles(h.at.Add(24*time.Hour), nil, 4)
	require.NoError(t, err)
	require.Len(t, due.Runs, 3)
	for _, run := range due.Runs {
		h.at = h.at.Add(24 * time.Hour)
		h.ok(lifeExpiry(&run))
	}
	require.Zero(t, lifeUsage(h).Pending)
}

func TestLifecyclePauseAndTenantCapsIncludePendingIntents(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	p := djob.DefaultJobLifecyclePolicy()
	p.MaxRunning, p.MaxPaused = 1, 1
	lifePolicy(h, "t", p)
	h.launch("t", "job", "r")
	h.launch("t", "job", "second")
	owner := h.claimJob("t", "r", "a")
	h.reject(jc(JobCommand{Claim: &ClaimJob{JobOwner: JobOwner{TenantID: "t", RunID: "second", AttemptID: "a", OwnerID: "worker"}, LeaseUntil: h.at.Add(time.Minute)}}), "lifecycle_limit")
	pause := h.ok(interactiveChange("owner", djob.JobControlChange{Pause: true})).Job.Run
	require.Equal(t, JobRunning, pause.Status)
	require.EqualValues(t, 1, lifeUsage(h).Paused)
	h.reject(dependencyChange("second", djob.JobControlChange{Pause: true}), "lifecycle_limit")
	h.at = h.at.Add(time.Second)
	parked := h.ok(jc(JobCommand{Park: &ParkJob{JobOwner: owner, Quiescent: true}})).Job.Run
	require.Equal(t, pause.Lifecycle.Deadline, parked.Lifecycle.Deadline)
	require.Zero(t, lifeUsage(h).Running)
	h.at = parked.Lifecycle.Deadline
	h.reject(interactiveChange("owner", djob.JobControlChange{Resume: true, ExpectedRevision: 1}), "lifecycle_expired")
	h.ok(lifeExpiry(parked))
	require.Zero(t, lifeUsage(h).Paused)
	h.ok(dependencyChange("second", djob.JobControlChange{Pause: true}))
}

func TestLifecyclePolicyValidationAndSnapshotIntegrity(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	for _, change := range []func(*djob.JobLifecyclePolicy){
		func(p *djob.JobLifecyclePolicy) { p.MaxIdleTime = 0 },
		func(p *djob.JobLifecyclePolicy) { p.MaxHistoryBytes = 0 },
		func(p *djob.JobLifecyclePolicy) { p.MinPollInterval = -1 },
		func(p *djob.JobLifecyclePolicy) { p.MaxLifetime = 366 * 24 * time.Hour },
		func(p *djob.JobLifecyclePolicy) { p.Class = "continuous" },
		func(p *djob.JobLifecyclePolicy) { p.Class = "unbounded" },
	} {
		p := djob.DefaultJobLifecyclePolicy()
		change(&p)
		h.reject(lifeChange("t", "", djob.JobLifecycleChange{Policy: &p}), "invalid")
	}
	lifePolicy(h, "t", djob.DefaultJobLifecyclePolicy())
	invalid := lifeChange("t", "r", djob.JobLifecycleChange{Extend: time.Second, Revoke: true})
	require.False(t, invalid.Job.RecoveryWork())
	h.reject(invalid, "invalid")
	h.launch("t", "job", "r")
	require.NoError(t, h.db.db.Update(func(tx *bbolt.Tx) error { return tx.DeleteBucket(jobLifecycleDueBucket) }))
	require.ErrorContains(t, h.db.db.Update(initializeJobLifecycle), "missing lifecycle bucket")
	require.ErrorContains(t, h.db.db.View(func(tx *bbolt.Tx) error { _, _, err := validateCompactSchema(tx); return err }), "missing bucket")
}

// A stopped job can simultaneously be a parent and another run's prerequisite.
// It must release its own wait without publishing an invented child outcome.
func TestLifecycleStoppedParentDetachesAndWithholdsUnknown(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "binding")
	p := djob.DefaultJobLifecyclePolicy()
	p.MaxLifetime = time.Minute
	lifePolicy(h, "t", p)
	middle := h.launch("t", "job", "middle")
	owner := h.claimJob("t", "middle", "first")
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobDoAction, Operation: "submit"}}))
	h.ok(jc(JobCommand{CompleteAction: &CompleteJobAction{JobOwner: owner, Sequence: 1, Status: EffectSucceeded}}))
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, ExpectedStep: 1, Kind: JobWait, WaitKey: djob.DependencyWaitKey, ReleaseOnWait: true, Quiescent: true}}))
	h.at = h.at.Add(30 * time.Second)
	original := h.launch("t", "job", "outer")
	h.launch("t", "job", "independent")
	h.ok(dependOn("outer", "middle"))
	h.ok(dependOn("middle", "independent"))
	h.at = middle.Lifecycle.Deadline
	stopped := h.ok(lifeExpiry(middle)).Job.Run
	require.Equal(t, JobUnknown, stopped.Status)
	require.Nil(t, stopped.Dependency)
	require.Equal(t, []string{"outer"}, stopped.Dependents)
	restoreDependencyState(t, h)
	unrelated := dependencyView(t, h, "independent").Run
	require.Empty(t, unrelated.Dependents)
	require.False(t, unrelated.CancelRequested)
	require.Equal(t, JobReady, unrelated.Status)
	require.Nil(t, dependencyView(t, h, "outer").Event)
	require.EqualValues(t, 3, lifeUsage(h).Pending)
	p.MaxTenantHistoryBytes = 1
	lifePolicy(h, "t", p)
	h.ok(jc(JobCommand{Resolve: &ResolveJob{TenantID: "t", RunID: "middle", ExpectedStep: stopped.Step, Actor: "operator", Reason: "provider confirmed", Status: JobSucceeded, Result: []byte("response")}}))
	restoreDependencyState(t, h)
	outer := dependencyView(t, h, "outer")
	require.Equal(t, original.Lifecycle.Deadline, outer.Run.Lifecycle.Deadline)
	require.False(t, outer.Run.Lifecycle.Elapsed)
	require.Equal(t, JobSucceeded, outer.Run.Dependency.Status)
	require.Equal(t, []byte("response"), outer.Run.Dependency.Result)
	require.EqualValues(t, 2, lifeUsage(h).Pending)
}
