package db

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	djob "github.com/duravela/djob/sdk/go"
	"github.com/stretchr/testify/require"
)

// Generate linearizations of an ordered worker trace with independently
// arriving commands. The oracle follows the input trace, never a returned
// status. A seed fixes the trace, including the cut for snapshot recovery.
func TestInteractiveJobInterleavings(t *testing.T) {
	// Cover callbacks before and after release, and both resolution orders
	// with and without a durable action result at lease expiry.
	traces := [][]string{
		{"callback", "record", "release", "reclaim", "complete"},
		{"record", "release", "callback", "reclaim", "complete"},
		{"expire", "resolve", "clear"},
		{"expire", "clear", "resolve"},
		{"record", "expire", "resolve", "clear"},
		{"record", "expire", "clear", "resolve"},
	}
	for seed := range 2 * len(traces) {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(uint64(seed), 42))
			steps := slices.Clone(traces[seed%len(traces)])
			// Inserting at random positions preserves the child worker's order.
			extra := []string{"toggle", "toggle", "stale-control", "stale-decision", "retry"}
			if seed >= len(traces) {
				extra = append(extra, "cancel")
			}
			for _, step := range extra {
				steps = slices.Insert(steps, rng.IntN(len(steps)+1), step)
			}
			steps = slices.Insert(steps, 1+rng.IntN(len(steps)-1), "restore")
			t.Log(steps)
			runJobInterleaving(t, steps)
		})
	}
}

func runJobInterleaving(t *testing.T, steps []string) {
	h := newChannelHarness(t)
	h.job("t", "group", "job", "driver", "bus")
	send := func(c StateCommand, rejection string) StateResult {
		t.Helper()
		if c.Job.ResolveResource == nil {
			c.JobObservedAt = h.at
		}
		if rejection != "" {
			return h.reject(c, rejection)
		}
		return h.ok(c)
	}
	send(lifeLaunch("parent"), "")
	send(lifeLaunch("child"), "")
	link := dependOn("parent", "child")
	link.RequestID, link.At = "link", h.at
	linked := send(link, "")
	first := JobOwner{TenantID: "t", RunID: "child", OwnerID: "worker", AttemptID: "one"}
	second := JobOwner{TenantID: "t", RunID: "child", OwnerID: "replacement", AttemptID: "two"}
	until := h.at.Add(time.Minute)
	send(jc(JobCommand{Claim: &ClaimJob{JobOwner: first, LeaseUntil: until}}), "")
	action := jc(JobCommand{Advance: &AdvanceJob{JobOwner: first, Kind: JobDoAction, Operation: "write"}})
	action.RequestID, action.At = "permission", h.at
	permission := send(action, "")
	outcome := JobStatus("")
	child, effect, bus := JobRunning, EffectAuthorized, ResourceOwned
	epoch, revision := uint64(1), uint64(1)
	var paused, cancelled, signalled bool
	for _, step := range steps {
		h.at = h.at.Add(time.Second)
		switch step {
		case "toggle":
			cmd := dependencyChange("parent", djob.JobControlChange{ExpectedRevision: revision, Pause: !paused, Resume: paused})
			if cancelled {
				send(cmd, "not_ready")
				break
			}
			send(cmd, "")
			revision++
			paused = !paused
		case "cancel":
			before := dependencyView(t, h, "child").Run.Lifecycle
			send(jc(JobCommand{Cancel: &CancelJob{TenantID: "t", RunID: "parent", Reason: "abandoned"}}), "")
			require.Equal(t, before, dependencyView(t, h, "child").Run.Lifecycle)
			cancelled, paused = true, false
		case "stale-control":
			send(dependencyChange("parent", djob.JobControlChange{Pause: true}), "revision_conflict")
		case "stale-decision":
			stale := action
			stale.RequestID, stale.At = "", h.at
			if bus == ResourceOwned && epoch == 1 {
				send(stale, "step_conflict")
			} else {
				send(stale, "stale_owner")
			}
		case "restore", "retry":
			before := lifeUsage(h)
			if step == "restore" {
				restoreDependencyState(t, h)
			}
			require.Equal(t, linked, send(link, ""))
			require.Equal(t, permission, send(action, ""))
			conflict := action
			conflict.At = conflict.At.Add(time.Nanosecond)
			send(conflict, "request_conflict")
			require.Equal(t, before, lifeUsage(h))
		case "record":
			send(jc(JobCommand{CompleteAction: &CompleteJobAction{
				JobOwner: first, Sequence: 1,
				Status: EffectSucceeded, Result: []byte("written"),
			}}), "")
			effect = EffectSucceeded
		case "callback":
			send(jc(JobCommand{Signal: &SignalJob{TenantID: "t", RunID: "child", Key: "done", EventID: "e"}}), "")
			signalled = true
			if child == JobWaiting {
				child = JobReady
			}
		case "release":
			send(jc(JobCommand{Advance: &AdvanceJob{
				JobOwner: first, ExpectedStep: 1,
				Kind: JobWait, WaitKey: "done", ReleaseOnWait: true, Quiescent: true,
			}}), "")
			bus, child = ResourceAvailable, JobWaiting
			if signalled {
				child = JobReady
			}
		case "reclaim":
			send(jc(JobCommand{Claim: &ClaimJob{JobOwner: second, LeaseUntil: h.at.Add(time.Minute)}}), "")
			epoch++
			bus, child = ResourceOwned, JobRunning
		case "complete":
			send(jc(JobCommand{Advance: &AdvanceJob{
				JobOwner: second, ExpectedStep: 2, EventID: "e",
				Kind: JobComplete, Status: JobSucceeded, Quiescent: true,
			}}), "")
			outcome, child, bus = JobSucceeded, JobSucceeded, ResourceAvailable
		case "expire":
			h.at = until
			send(jc(JobCommand{Expire: &ExpireJob{JobOwner: first, LeaseUntil: until}}), "")
			bus, child = ResourceBlocked, JobUnknown
			if effect == EffectAuthorized {
				effect = EffectUnknown
			}
			send(jc(JobCommand{CompleteAction: &CompleteJobAction{
				JobOwner: first, Sequence: 1, Status: EffectSucceeded, Result: []byte("late"),
			}}), "stale_owner")
		case "resolve":
			send(jc(JobCommand{Resolve: &ResolveJob{
				TenantID: "t", RunID: "child", ExpectedStep: 1,
				Status: JobFailed, Actor: "ops", Reason: "reconciled",
			}}), "")
			outcome, child = JobFailed, JobFailed
		case "clear":
			send(jc(JobCommand{ResolveResource: &ResolveJobResource{
				ResourceID: "bus", Epoch: epoch,
				Actor: "ops", Reason: "isolated", Quiescent: true,
			}}), "")
			bus = ResourceAvailable
		default:
			t.Fatal(step)
		}

		// Recompute the expected join independently of order. Neither a pause
		// nor an unknown child outcome is a completion notification.
		p := dependencyView(t, h, "parent")
		c := dependencyView(t, h, "child").Run
		expected := JobWaiting
		switch {
		case cancelled:
			expected = JobCancelled
		case paused:
			expected = JobPaused
		case outcome != "":
			expected = JobReady
		}
		require.Equal(t, expected, p.Run.Status, step)
		require.Equal(t, revision, p.Run.Control.Revision, step)
		require.Equal(t, child, c.Status, step)
		require.Equal(t, !cancelled && outcome == "", slices.Contains(c.Dependents, "parent"), step)
		if outcome == "" {
			require.Nil(t, p.Event, step)
		} else if !cancelled {
			evidence, err := djob.DecodeJobDependency(p.Event)
			require.NoError(t, err, step)
			require.Equal(t, "child", evidence.RunID, step)
			require.Equal(t, outcome, evidence.Status, step)
		}
		a, err := h.db.GetJobAction("t", "child", 1)
		require.NoError(t, err)
		require.Equal(t, effect, a.Status, step)
		if effect == EffectSucceeded {
			require.Equal(t, []byte("written"), a.Result, step)
		}
		resource, err := h.db.GetJobResource("bus")
		require.NoError(t, err)
		require.Equal(t, bus, resource.State, step)
		require.Equal(t, epoch, resource.Epoch, step)
		require.Empty(t, p.Run.OwnerID, step)
		if bus == ResourceOwned {
			owner := first
			if epoch == 2 {
				owner = second
			}
			require.Equal(t, owner.OwnerID, c.OwnerID, step)
			require.Equal(t, owner.OwnerID, resource.OwnerID, step)
			require.Equal(t, owner.AttemptID, resource.AttemptID, step)
		} else {
			require.Empty(t, c.OwnerID, step)
		}
		want := djob.JobLifecycleUsage{TenantID: "t", Actions: 1, HistoryBytes: p.Run.Lifecycle.HistoryBytes + c.Lifecycle.HistoryBytes}
		if !cancelled {
			want.Pending++
		}
		if outcome == "" {
			want.Pending++
		}
		if paused {
			want.Paused = 1
		}
		if bus == ResourceOwned {
			want.Running = 1
		}
		if bus != ResourceAvailable {
			want.HeldResources = 1
		}
		require.Equal(t, want, lifeUsage(h), step)
	}
}
