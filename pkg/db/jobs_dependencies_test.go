package db

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	djob "github.com/duravela/djob/sdk/go"
	wire "github.com/duravela/djob/sdk/go/worker/protocol/v1"
	workerpb "github.com/duravela/djob/sdk/go/worker/protocol/v2"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func dependencyChange(id string, change djob.JobControlChange) StateCommand {
	return jc(JobCommand{Control: &ControlJob{TenantID: "t", RunID: id, Actor: "controller", Change: change}})
}

func dependOn(parent, child string) StateCommand {
	return dependencyChange(parent, djob.JobControlChange{Dependency: &djob.DependencyRequest{RunID: child}})
}

func dependencyView(t *testing.T, h *channelHarness, id string) JobView {
	t.Helper()
	v, err := h.db.GetJobView("t", id)
	require.NoError(t, err)
	return v
}

func restoreDependencyState(t *testing.T, h *channelHarness) {
	t.Helper()
	var snapshot bytes.Buffer
	require.NoError(t, h.db.Snapshot(&snapshot))
	q, err := NewDB(filepath.Join(t.TempDir(), "jobs.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = q.Close() })
	require.NoError(t, q.RestoreAt(&snapshot, h.index))
	h.db = q
}

func TestJobDependencyAtomicSpawnPausedRecoveryAndRetention(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	h.ok(dependencyChange("parent", djob.JobControlChange{Launch: &djob.ControlledLaunch{DefinitionID: "job", DefinitionRevision: 1, Paused: true}}))
	spawn := dependencyChange("parent", djob.JobControlChange{ExpectedRevision: 1, Dependency: &djob.DependencyRequest{RunID: "child", DefinitionID: "job", DefinitionRevision: 1}})
	h.limits(JobLimits{TenantID: "t", MaxStoredRuns: 1})
	h.reject(spawn, "quota_exceeded")
	_, err := h.db.GetJobRun("t", "child")
	require.Error(t, err)
	require.Nil(t, dependencyView(t, h, "parent").Run.Dependency)
	h.limits(JobLimits{TenantID: "t", MaxStoredRuns: 2, MaxInboxEvents: 1})
	spawn.RequestID = "spawn-once"
	spawn.At = h.at
	linked := h.ok(spawn)
	require.Equal(t, JobPaused, linked.Job.Run.Status)
	require.Equal(t, uint64(2), linked.Job.Run.Control.Revision)
	child := dependencyView(t, h, "child").Run
	require.Equal(t, "parent", child.ParentID)
	require.Equal(t, "controller", child.Control.Controller)
	require.Equal(t, uint64(1), child.Control.Revision)
	require.Equal(t, []string{"parent"}, child.Dependents)
	require.Equal(t, uint64(2), h.usage("t").PendingRuns)
	h.reject(jc(JobCommand{Cancel: &CancelJob{TenantID: "t", RunID: "child"}}), "resource_denied")
	restoreDependencyState(t, h)
	require.Equal(t, linked, h.ok(spawn))
	require.Equal(t, JobWaiting, h.ok(dependencyChange("parent", djob.JobControlChange{ExpectedRevision: 2, Resume: true})).Job.Run.Status)
	h.ok(dependencyChange("parent", djob.JobControlChange{ExpectedRevision: 3, Pause: true}))
	// Even an ordinary signal with the same ID cannot satisfy the dependency.
	h.ok(dependencyChange("parent", djob.JobControlChange{ExpectedRevision: 4, Signal: &djob.JobMessage{EventID: "child", Key: djob.DependencyWaitKey, Data: []byte("forged")}}))
	require.Nil(t, dependencyView(t, h, "parent").Event)
	owner := h.claimJob("t", "child", "a")
	h.at = h.at.Add(time.Second)
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobComplete, Status: JobSucceeded, Result: []byte("result"), Quiescent: true}}))
	require.Equal(t, uint64(1), h.usage("t").InboxEvents)
	require.Equal(t, uint64(1), h.usage("t").PendingRuns)
	require.Equal(t, JobPaused, dependencyView(t, h, "parent").Run.Status)
	require.Empty(t, dependencyView(t, h, "child").Run.Dependents)
	h.ok(jc(purge("t", "child", 1, h.at, 10)))
	restoreDependencyState(t, h)
	h.ok(dependencyChange("parent", djob.JobControlChange{ExpectedRevision: 4, Resume: true}))
	owner = h.claimJob("t", "parent", "a")
	view := dependencyView(t, h, "parent")
	// The v2 worker receives only the ordinary View event projection.
	packed, err := proto.Marshal(workerpb.EncodeCommand(&wire.Command{View: &djob.View{Run: *view.Run, Event: view.Event, Now: h.at}}))
	require.NoError(t, err)
	var command workerpb.Command
	require.NoError(t, proto.Unmarshal(packed, &command))
	decoded, err := workerpb.DecodeCommand(&command)
	require.NoError(t, err)
	notification, err := djob.DecodeJobDependency(decoded.View.Event)
	require.NoError(t, err)
	require.Equal(t, view.Run.Dependency, notification)
	require.Equal(t, []byte("result"), notification.Result)
	clone := notification.Clone()
	clone.Result[0] = 'R'
	require.Equal(t, []byte("result"), notification.Result)
	forged, err := h.db.GetJobEvent("t", "parent", "child")
	require.NoError(t, err)
	forged.Data = view.Event.Data
	_, err = djob.DecodeJobDependency(forged)
	require.Error(t, err)
	h.reject(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobCheckpoint}}), "event_conflict")
	h.reject(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobCheckpoint, EventID: "other"}}), "event_conflict")
	h.reject(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobDoAction, EventID: view.Event.ID, Operation: "missing-binding"}}), "invalid")
	require.Equal(t, view.Event, dependencyView(t, h, "parent").Event)
	advanced := h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobCheckpoint, EventID: view.Event.ID}})).Job.Run
	require.Equal(t, h.at, advanced.Dependency.ConsumedAt)
	require.Empty(t, advanced.Dependency.Result)
	require.Nil(t, dependencyView(t, h, "parent").Event)
	h.reject(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, ExpectedStep: 1, Kind: JobCheckpoint, EventID: view.Event.ID}}), "event_conflict")
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, ExpectedStep: 1, Kind: JobComplete, Status: JobSucceeded, Quiescent: true}}))
	event, err := h.db.GetJobEvent("t", "parent", "child")
	require.NoError(t, err)
	require.Zero(t, event.ConsumedAt)
}

func TestJobDependencyWaitMarkerUnknownAndResolution(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "driver")
	h.launch("t", "job", "parent")
	h.launch("t", "job", "child")
	owner := h.claimJob("t", "parent", "a")
	h.reject(dependOn("parent", "child"), "not_ready")
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobWait, WaitKey: djob.DependencyWaitKey, State: []byte("resume")}}))
	owner = h.claimJob("t", "child", "a")
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobDoAction, Operation: "write"}}))
	h.ok(dependOn("parent", "child"))
	h.reject(jc(JobCommand{Claim: &ClaimJob{JobOwner: JobOwner{TenantID: "t", RunID: "parent", AttemptID: "b", OwnerID: "w"}, LeaseUntil: h.at.Add(time.Minute)}}), "not_ready")
	h.at = h.at.Add(time.Minute)
	h.ok(jc(JobCommand{Expire: &ExpireJob{JobOwner: owner, LeaseUntil: h.at}}))
	require.Equal(t, JobUnknown, dependencyView(t, h, "child").Run.Status)
	v := dependencyView(t, h, "parent")
	require.Equal(t, JobWaiting, v.Run.Status)
	require.Nil(t, v.Event)
	require.Empty(t, v.Run.Dependency.Status)
	h.ok(jc(JobCommand{Resolve: &ResolveJob{TenantID: "t", RunID: "child", ExpectedStep: 1, Status: JobFailed, Actor: "operator", Reason: "checked target"}}))
	v = dependencyView(t, h, "parent")
	require.Equal(t, JobReady, v.Run.Status)
	require.Equal(t, []byte("resume"), v.Run.State)
	d, err := djob.DecodeJobDependency(v.Event)
	require.NoError(t, err)
	require.Equal(t, JobFailed, d.Status)
	require.Equal(t, uint64(2), d.Step)
	// Linking after completion delivers the same known outcome immediately.
	h.launch("t", "job", "late")
	h.ok(dependOn("late", "child"))
	require.Equal(t, JobReady, dependencyView(t, h, "late").Run.Status)
	require.Equal(t, JobFailed, dependencyView(t, h, "late").Run.Dependency.Status)
}

func TestJobDependencyTenantCycleAndCancellation(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	h.job("other", "", "job", "")
	h.launch("other", "job", "foreign")
	for _, id := range []string{"a", "b", "c"} {
		h.launch("t", "job", id)
	}
	h.reject(dependOn("a", "foreign"), "not_found")
	h.reject(dependOn("a", "a"), "dependency_cycle")
	h.reject(dependencyChange("a", djob.JobControlChange{Dependency: &djob.DependencyRequest{RunID: "missing-revision", DefinitionID: "job"}}), "invalid")
	h.reject(dependencyChange("a", djob.JobControlChange{Dependency: &djob.DependencyRequest{RunID: "stale", DefinitionID: "job", DefinitionRevision: 2}}), "revision_conflict")
	h.ok(dependOn("a", "b"))
	h.ok(dependOn("b", "c"))
	h.reject(dependOn("c", "a"), "dependency_cycle")
	require.Equal(t, JobReady, dependencyView(t, h, "c").Run.Status)
	h.ok(jc(JobCommand{Cancel: &CancelJob{TenantID: "t", RunID: "b"}}))
	require.Empty(t, dependencyView(t, h, "c").Run.Dependents)
	require.Equal(t, JobReady, dependencyView(t, h, "c").Run.Status)
	require.Equal(t, JobReady, dependencyView(t, h, "a").Run.Status)
	notice, err := djob.DecodeJobDependency(dependencyView(t, h, "a").Event)
	require.NoError(t, err)
	require.Equal(t, JobCancelled, notice.Status)
}

func TestJobDependencyBoundedFanoutAndNoDisplacedWait(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	h.launch("t", "job", "prerequisite")
	h.launch("t", "job", "waiting")
	owner := h.claimJob("t", "waiting", "a")
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobWait, WaitKey: "existing", WakeAt: h.at.Add(time.Minute)}}))
	h.reject(dependOn("waiting", "prerequisite"), "not_ready")
	for i := 0; i < maxJobDependents; i++ {
		id := fmt.Sprint(i)
		h.launch("t", "job", id)
		h.ok(dependOn(id, "prerequisite"))
	}
	h.launch("t", "job", "last")
	h.reject(dependOn("last", "prerequisite"), "dependency_limit")
	h.ok(jc(JobCommand{Cancel: &CancelJob{TenantID: "t", RunID: "0"}}))
	h.ok(dependOn("last", "prerequisite"))
	h.ok(jc(JobCommand{Cancel: &CancelJob{TenantID: "t", RunID: "prerequisite"}}))
	for _, id := range dependencyView(t, h, "prerequisite").Run.Dependents {
		t.Errorf("stale reverse edge to %s", id)
	}
	for i := 1; i < maxJobDependents; i++ {
		require.Equal(t, JobCancelled, dependencyView(t, h, fmt.Sprint(i)).Run.Dependency.Status)
	}
	require.Equal(t, JobCancelled, dependencyView(t, h, "last").Run.Dependency.Status)
}

func TestJobDependencyReusesSlotWithoutDisplacingSignals(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	for _, id := range []string{"parent", "first", "second"} {
		h.launch("t", "job", id)
	}
	h.ok(dependOn("parent", "first"))
	h.ok(jc(JobCommand{Cancel: &CancelJob{TenantID: "t", RunID: "first"}}))
	link := dependencyChange("parent", djob.JobControlChange{ExpectedRevision: 1, Dependency: &djob.DependencyRequest{RunID: "second"}})
	h.reject(link, "not_ready")
	owner := h.claimJob("t", "parent", "first-attempt")
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobWait, WaitKey: djob.DependencyWaitKey, EventID: "first"}}))
	h.ok(link)
	h.ok(jc(JobCommand{Cancel: &CancelJob{TenantID: "t", RunID: "second"}}))
	v := dependencyView(t, h, "parent")
	require.Equal(t, "second", v.Event.ID)
	owner = h.claimJob("t", "parent", "second-attempt")
	h.reject(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, ExpectedStep: 1, Kind: JobCheckpoint, EventID: "first"}}), "event_conflict")
	h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, ExpectedStep: 1, Kind: JobWait, WaitKey: djob.DependencyWaitKey, EventID: "second"}}))
	h.ok(jc(JobCommand{Signal: &SignalJob{TenantID: "t", RunID: "parent", EventID: "early", Key: djob.DependencyWaitKey}}))
	// The marker remains a legal ordinary key for existing jobs. A controller
	// cannot replace an already delivered inbox message with a prerequisite.
	h.reject(dependencyChange("parent", djob.JobControlChange{ExpectedRevision: 2, Dependency: &djob.DependencyRequest{RunID: "first"}}), "not_ready")
	v = dependencyView(t, h, "parent")
	require.Equal(t, "early", v.Event.ID)
	_, err := djob.DecodeJobDependency(v.Event)
	require.Error(t, err)
}

func TestJobDependencyBoundsCycleChecks(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	h.launch("t", "job", "root")
	for i := 0; i <= maxDependencyWalk+1; i++ {
		h.launch("t", "job", fmt.Sprint(i))
		if i > 0 {
			h.ok(dependOn(fmt.Sprint(i-1), fmt.Sprint(i)))
		}
	}
	h.reject(dependOn("root", "0"), "dependency_limit")
	require.Nil(t, dependencyView(t, h, "root").Run.Dependency)
	require.Empty(t, dependencyView(t, h, "0").Run.Dependents)
	h.ok(dependOn("root", "1"))
}

func TestJobDependencyNotificationDoesNotConsumeSameIDFromInbox(t *testing.T) {
	h := newChannelHarness(t)
	h.job("t", "", "job", "")
	h.launch("t", "job", "parent")
	h.launch("t", "job", "child")
	h.ok(dependOn("parent", "child"))
	h.ok(jc(JobCommand{Signal: &SignalJob{TenantID: "t", RunID: "parent", EventID: "child", Key: "next", Data: []byte("independent")}}))
	h.ok(jc(JobCommand{Cancel: &CancelJob{TenantID: "t", RunID: "child"}}))
	owner := h.claimJob("t", "parent", "first")
	next := h.ok(jc(JobCommand{Advance: &AdvanceJob{JobOwner: owner, Kind: JobWait, ReleaseOnWait: true, Quiescent: true, WaitKey: "next", EventID: "child"}}))
	require.Equal(t, JobReady, next.Job.Run.Status)
	v := dependencyView(t, h, "parent")
	require.Equal(t, "next", v.Event.Key)
	require.Equal(t, []byte("independent"), v.Event.Data)
	require.True(t, v.Event.ConsumedAt.IsZero())
}
