package db

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	djob "github.com/duravela/djob/sdk/go"
	"github.com/stretchr/testify/require"
	"go.etcd.io/bbolt"
)

func (h *channelHarness) diagnostic(tenant, runID string) JobDiagnostic {
	h.t.Helper()
	page, err := h.db.JobDiagnostics(tenant, runID, nil, 1, false, h.at)
	require.NoError(h.t, err)
	require.Len(h.t, page.Runs, 1)
	require.Empty(h.t, page.NextCursor)
	require.Equal(h.t, h.index, page.AppliedIndex)
	require.Equal(h.t, h.at, page.ObservedAt)
	require.Equal(h.t, tenant, page.Runs[0].TenantID)
	require.Equal(h.t, runID, page.Runs[0].RunID)
	require.NotEmpty(h.t, page.Runs[0].Gates)
	return page.Runs[0]
}

func TestJobDiagnosticsTenantPageSurvivesPurge(t *testing.T) {
	h := newChannelHarness(t)
	for _, tenant := range []string{"t", "t\x00"} {
		h.job(tenant, "", "job", "")
		p, err := h.db.JobDiagnostics(tenant, "", nil, 16, false, h.at)
		require.NoError(t, err)
		require.NotNil(t, p.Runs)
		require.Empty(t, p.Runs)
		require.True(t, p.ValidContinuation())
		h.launch(tenant, "job", "a")
		h.launch(tenant, "job", "a\x00/1")
	}
	first, err := h.db.JobDiagnostics("t", "", nil, 1, false, h.at)
	require.NoError(t, err)
	require.Len(t, first.Runs, 1)
	require.True(t, first.Runs[0].Legacy)
	require.Equal(t, "a", first.Runs[0].RunID)
	require.Equal(t, []byte(jobKey("t", "a")), first.NextCursor)
	require.True(t, first.ValidContinuation())
	bad := first
	bad.NextCursor = []byte(jobKey("t", "a\x00/1"))
	require.False(t, bad.ValidContinuation())
	for _, tc := range []struct {
		tenant, id string
		cursor     []byte
		limit      int
	}{
		{"", "", nil, 1},
		{"t", " ", nil, 1},
		{"t", "a", first.NextCursor, 1},
		{"t\x00", "", first.NextCursor, 1},
		{"t", "", first.NextCursor[:len(first.NextCursor)-1], 2},
		{"t", "", []byte(jobKey("t", "a", "b")), 1},
		{"t", "", nil, 0},
		{"t", "", nil, 17},
	} {
		_, err := h.db.JobDiagnostics(tc.tenant, tc.id, tc.cursor, tc.limit, true, h.at)
		var refusal *CommandRejection
		require.ErrorAs(t, err, &refusal)
		require.Equal(t, "invalid", refusal.Code)
	}
	h.ok(jc(JobCommand{Cancel: &CancelJob{TenantID: "t", RunID: "a"}}))
	h.ok(jc(purge("t", "a", 0, h.at, 16)))
	restoreDependencyState(t, h)
	for id, code := range map[string]string{"a": "gone", "missing": "not_found"} {
		_, err := h.db.JobDiagnostics("t", id, nil, 1, false, h.at)
		var refusal *CommandRejection
		require.ErrorAs(t, err, &refusal)
		require.Equal(t, code, refusal.Code)
	}
	next, err := h.db.JobDiagnostics("t", "", first.NextCursor, 1, false, h.at)
	require.NoError(t, err)
	require.Empty(t, next.NextCursor)
	require.Len(t, next.Runs, 1)
	require.Equal(t, "a\x00/1", next.Runs[0].RunID)
	require.Equal(t, "t", next.Runs[0].TenantID)
}

func TestJobDiagnosticsPayloadBudgetAndRedaction(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "driver")
	secret := bytes.Repeat([]byte("private-"), 1<<17)
	h.ok(jc(JobCommand{PutBinding: &PutJobBinding{ExpectedRevision: 1, Binding: JobBinding{TenantID: "t", ID: "driver", Driver: "test", DriverVersion: "1", Config: secret}}}))
	h.ok(jc(JobCommand{PutDefinition: &PutJobDefinition{ExpectedRevision: 1, Definition: JobDefinition{TenantID: "t", ID: "job", Runtime: StepRuntime, Handler: "test", HandlerVersion: "1", BindingID: "driver", Input: secret}}}))
	lifePolicy(h, "t", djob.DefaultJobLifecyclePolicy())
	for _, id := range []string{"a", "b"} {
		h.ok(jc(JobCommand{Launch: &LaunchJob{TenantID: "t", DefinitionID: "job", DefinitionRevision: 2, RunID: id}}))
	}
	owner := h.claimJob("t", "a", "attempt")
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobDoAction, Operation: "submit", Input: secret, State: secret}}))
	require.Equal(t, []string{"effect_pending"}, h.diagnostic("t", "a").Gates)
	h.ok(jc(JobCommand{CompleteAction: &CompleteJobAction{JobOwner: owner, Sequence: 1, Status: EffectSucceeded, Result: secret, SessionLost: true}}))
	// The first row exceeds the soft read budget. It must still be individually
	// accessible without retaining any of the five megabytes in the response.
	p, err := h.db.JobDiagnostics("t", "", nil, 16, false, h.at)
	require.NoError(t, err)
	require.Len(t, p.Runs, 1)
	require.True(t, p.ValidContinuation())
	require.Contains(t, p.Runs[0].Gates, "session_lost")
	require.Equal(t, EffectSucceeded, p.Runs[0].PendingActionStatus)
	b, err := json.Marshal(p)
	require.NoError(t, err)
	require.Less(t, len(b), 8192)
	require.NotContains(t, string(b), "private")
	second, err := h.db.JobDiagnostics("t", "", p.NextCursor, 16, false, h.at)
	require.NoError(t, err)
	require.Empty(t, second.NextCursor)
	require.Len(t, second.Runs, 1)
	require.Equal(t, "b", second.Runs[0].RunID)
}

func TestJobDiagnosticsClockObservationCannotExpireOrRelease(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "group", "job", "driver", "bus")
	lifePolicy(h, "t", djob.DefaultJobLifecyclePolicy())
	h.launch("t", "job", "r")
	owner := h.claimJob("t", "r", "a")
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobWait, WaitKey: "report", WakeAt: h.at.Add(10 * time.Second)}}))
	row := h.diagnostic("t", "r")
	require.Equal(t, []string{"wait_event_or_timer"}, row.Gates)
	require.Equal(t, "resource_hold", row.DeadlineCause)
	require.True(t, row.Resources[0].Held)
	require.Equal(t, owner.OwnerID, row.OwnerID)
	before, err := h.db.GetJobRun("t", "r")
	require.NoError(t, err)
	usage := lifeUsage(h)
	h.at = row.WakeAt
	require.Equal(t, []string{"timer_due"}, h.diagnostic("t", "r").Gates)
	h.at = row.Lifecycle.Deadline
	due := h.diagnostic("t", "r")
	require.Contains(t, due.Gates, "expired")
	require.Contains(t, due.Gates, "lease_due")
	require.False(t, due.Lifecycle.Elapsed)
	require.False(t, due.Lifecycle.Stopped)
	require.Empty(t, due.Lifecycle.ExpiryCause)
	require.True(t, due.Resources[0].Held)
	after, err := h.db.GetJobRun("t", "r")
	require.NoError(t, err)
	require.Equal(t, before, after)
	require.Equal(t, usage, lifeUsage(h))
	require.Equal(t, h.index, h.db.LastAppliedIndex())
	h.ok(lifeExpiry(before))
	row = h.diagnostic("t", "r")
	require.Contains(t, row.Gates, "stopped")
	require.Contains(t, row.Gates, "cancelling")
	require.True(t, row.Lifecycle.Elapsed)
	require.Equal(t, "resource_hold", row.Lifecycle.ExpiryCause)
	require.Empty(t, row.Lifecycle.Reason)
	require.True(t, row.Resources[0].Held)
}

func TestJobDiagnosticsLiveContentionAndTenantIsolation(t *testing.T) {
	h := newChannelHarness(t)
	h.ok(StateCommand{Configure: &ConfigureChannel{ID: "bus", GatewayID: "bus", Protocol: "fake", Endpoint: "test:502"}})
	h.ok(jc(JobCommand{PutResource: &PutJobResource{Spec: ResourceSpec{ID: "bus", ChannelID: "bus", Capacity: 1, Duplex: "half"}}}))
	for _, tenant := range []string{"t", "other-tenant"} {
		h.job(tenant, "group", "job", "driver", "bus")
	}
	h.launch("t", "job", "r")
	h.ok(StateCommand{Acquire: &AcquireChannel{ChannelID: "bus", OwnerID: "gateway-owner", LeaseUntil: h.at.Add(time.Minute)}})
	require.Equal(t, []string{"gateway_busy"}, h.diagnostic("t", "r").Gates)
	h.ok(StateCommand{Release: &ReleaseChannel{ChannelOwner: ChannelOwner{ChannelID: "bus", OwnerID: "gateway-owner", Epoch: 1}, Quiescent: true}})
	require.Equal(t, []string{"ready"}, h.diagnostic("t", "r").Gates)
	h.launch("other-tenant", "job", "other-run")
	owner := h.claimJob("other-tenant", "other-run", "outside-attempt")
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobDoAction, Operation: "external"}}))
	d := h.diagnostic("t", "r")
	require.Equal(t, []string{"resource_busy"}, d.Gates)
	require.False(t, d.Resources[0].Held)
	data, err := json.Marshal(d)
	require.NoError(t, err)
	for _, hidden := range []string{"other-tenant", "other-run", "outside-attempt", "gateway-owner", "test:502"} {
		require.NotContains(t, string(data), hidden)
	}
	p, err := h.db.JobDiagnostics("t", "r", nil, 1, true, h.at)
	require.NoError(t, err)
	res := p.Runs[0].Resources[0]
	require.Equal(t, owner.TenantID, res.OwnerTenantID)
	require.Equal(t, owner.RunID, res.OwnerRunID)
	h.at = h.at.Add(time.Minute)
	h.ok(jc(JobCommand{Expire: &ExpireJob{JobOwner: owner, LeaseUntil: h.at}}))
	restoreDependencyState(t, h)
	require.Equal(t, []string{"resource_blocked"}, h.diagnostic("t", "r").Gates)
	lost := h.diagnostic("other-tenant", "other-run")
	require.Equal(t, []string{"unknown", "effect_unknown", "resource_blocked"}, lost.Gates)
	require.False(t, lost.Resources[0].Held)
	h.ok(jc(JobCommand{Grant: &PutResourceGrant{ExpectedRevision: 1, Grant: ResourceGrant{TenantID: "t", ResourceID: "bus", Allowed: false}}}))
	d = h.diagnostic("t", "r")
	require.Equal(t, []string{"resource_denied"}, d.Gates)
	require.False(t, d.Resources[0].Granted)
}

func TestJobDiagnosticsAtomicPageRejectsMisplacedRow(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	h.launch("t", "job", "a")
	h.launch("t", "job", "b")
	require.NoError(t, h.db.db.Update(func(tx *bbolt.Tx) error {
		return writeRecord(tx, jobRunsBucket, jobKey("t", "b"), &JobRun{TenantID: "other", ID: "b"})
	}))
	// The next key is examined for pagination but its body must not be read.
	p, err := h.db.JobDiagnostics("t", "", nil, 1, false, h.at)
	require.NoError(t, err)
	require.NotEmpty(t, p.NextCursor)
	p, err = h.db.JobDiagnostics("t", "", nil, 2, true, h.at)
	require.Error(t, err)
	require.Zero(t, p)
}

func TestJobDiagnosticsQuotaAndClaimPressure(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "group", "job", "")
	h.launch("t", "job", "legacy")
	lifePolicy(h, "t", djob.DefaultJobLifecyclePolicy())
	h.launch("t", "job", "new")
	h.launch("t", "job", "running")
	owner := h.claimJob("t", "running", "owner")
	h.ok(jc(JobCommand{PutTenant: &PutJobTenant{ExpectedRevision: 1, Tenant: JobTenant{ID: "t", MaxRunning: 1}}}))
	h.ok(jc(JobCommand{PutGroup: &PutJobGroup{ExpectedRevision: 1, Group: JobGroup{ID: "group", TenantID: "t", Runtime: StepRuntime, MaxRunning: 1}}}))
	policy := djob.DefaultJobLifecyclePolicy()
	policy.MaxRunning = 1
	lifePolicy(h, "t", policy)
	// The two ordinary counter ceilings apply to both runs. The live
	// lifecycle ceiling only governs the newer one. Neither is a stop.
	old := h.diagnostic("t", "legacy")
	require.True(t, old.Legacy)
	require.Equal(t, []string{"tenant_full", "group_full"}, old.Gates)
	row := h.diagnostic("t", "new")
	require.Equal(t, []string{"lifecycle_capacity", "tenant_full", "group_full"}, row.Gates)
	require.False(t, row.Lifecycle.Elapsed)
	require.Equal(t, []string{"running"}, h.diagnostic("t", "running").Gates)
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobComplete, Status: JobSucceeded, Quiescent: true}}))
	require.Equal(t, []string{"ready"}, h.diagnostic("t", "new").Gates)
	// Current usage fits, but the next claim would exceed the tenant limit.
	// An unrelated run's history cannot revoke this pinned grant.
	usage := lifeUsage(h)
	policy.MaxTenantHistoryBytes = usage.HistoryBytes + 8191
	lifePolicy(h, "t", policy)
	before := h.diagnostic("t", "new")
	require.Equal(t, []string{"lifecycle_capacity"}, before.Gates)
	require.Equal(t, usage, lifeUsage(h))
	policy.MaxTenantHistoryBytes++
	lifePolicy(h, "t", policy)
	after := h.diagnostic("t", "new")
	require.Equal(t, []string{"ready"}, after.Gates)
	require.Equal(t, before.Lifecycle, after.Lifecycle)
}

func TestJobDiagnosticsPauseWaitAndDependency(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	lifePolicy(h, "t", djob.DefaultJobLifecyclePolicy())
	h.launch("t", "job", "r")
	owner := h.claimJob("t", "r", "owner")
	h.ok(interactiveChange("writer", djob.JobControlChange{Pause: true}))
	require.Equal(t, []string{"pause_requested"}, h.diagnostic("t", "r").Gates)
	h.ok(jc(JobCommand{Park: &ParkJob{JobOwner: owner, Quiescent: true}}))
	parked := h.diagnostic("t", "r")
	require.Equal(t, []string{"paused"}, parked.Gates)
	require.True(t, parked.PauseRequested)
	require.Equal(t, "pause", parked.DeadlineCause)
	require.EqualValues(t, 1, parked.ControlRevision)
	h.ok(interactiveChange("writer", djob.JobControlChange{ExpectedRevision: 1, Resume: true}))
	owner = h.claimJob("t", "r", "second")
	due := h.at.Add(time.Second)
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobWait, WakeAt: due}}))
	require.Equal(t, []string{"wait_timer"}, h.diagnostic("t", "r").Gates)
	h.at = due
	h.ok(jc(JobCommand{Wake: &WakeJob{TenantID: "t", RunID: "r", WakeAt: due}}))
	owner = h.claimJob("t", "r", "third")
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, ExpectedStep: 1, Kind: JobWait, WaitKey: "report"}}))
	require.Equal(t, []string{"wait_event"}, h.diagnostic("t", "r").Gates)
	h.ok(jc(JobCommand{Signal: &SignalJob{TenantID: "t", RunID: "r", EventID: "early", Key: "report"}}))
	require.Equal(t, []string{"ready"}, h.diagnostic("t", "r").Gates)

	h.launch("t", "job", "parent")
	h.ok(dependencyChange("parent", djob.JobControlChange{Dependency: &djob.DependencyRequest{DefinitionID: "job", DefinitionRevision: 1, RunID: "child"}}))
	parent := h.diagnostic("t", "parent")
	require.Equal(t, []string{"dependency"}, parent.Gates)
	require.Equal(t, "child", parent.DependencyID)
	require.Empty(t, parent.DependencyStatus)
	child := h.diagnostic("t", "child")
	require.Equal(t, "parent", child.ParentID)
	owner = h.claimJob("t", "child", "attempt")
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobComplete, Status: JobSucceeded, Result: []byte("secret"), Quiescent: true}}))
	require.Equal(t, []string{"terminal"}, h.diagnostic("t", "child").Gates)
	parent = h.diagnostic("t", "parent")
	require.Equal(t, JobSucceeded, parent.DependencyStatus)
	require.Equal(t, []string{"ready"}, parent.Gates)
	encoded, err := json.Marshal(parent)
	require.NoError(t, err)
	require.NotContains(t, string(encoded), "c2VjcmV0")
}
