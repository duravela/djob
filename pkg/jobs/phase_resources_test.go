package jobs

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/db"
	"github.com/duravela/djob/sdk/go"
	"github.com/stretchr/testify/require"
)

func releaseAfterSubmission(v View) (Decision, error) {
	switch string(v.Run.State) {
	case "":
		return Decision{Kind: db.JobDoAction, Operation: "submit", State: []byte("submitted")}, nil
	case "submitted":
		return Decision{Kind: db.JobWaitRelease, State: []byte("parked"), WaitKey: "report", WaitFor: time.Hour}, nil
	case "parked":
		if v.Event == nil || v.Event.Key != "report" {
			return Decision{}, errors.New("report missing")
		}
		return Decision{Kind: db.JobDoAction, Operation: "read", Input: v.Event.Data, State: []byte("reading")}, nil
	default:
		return Decision{Kind: db.JobComplete, Status: db.JobSucceeded, Result: v.Run.PendingAction.Result}, nil
	}
}

func TestPhaseReleaseRacingPauseReclaimsOnlyCurrentResources(t *testing.T) {
	b := newBackend(t)
	setupAction(t, b, true) // The group's "resource" stays mandatory in every phase.
	configureGateway(t, b, "bus")
	state(t, b, db.JobCommand{PutResource: &db.PutJobResource{Spec: db.ResourceSpec{ID: "lane", Duplex: "half", Capacity: 1}}})
	grant := func(id string, rev uint64, allowed bool) {
		t.Helper()
		state(t, b, db.JobCommand{Grant: &db.PutResourceGrant{ExpectedRevision: rev, Grant: db.ResourceGrant{TenantID: "t", ResourceID: id, Allowed: allowed}}})
	}
	grant("bus", 0, true)
	grant("lane", 0, true)
	change := func(update djob.JobControlChange) *db.JobRun {
		t.Helper()
		return state(t, b, db.JobCommand{Control: &db.ControlJob{TenantID: "t", RunID: "r", Actor: "controller", Change: update}}).Job.Run
	}
	change(djob.JobControlChange{Pause: true})
	change(djob.JobControlChange{ExpectedRevision: 1, Phase: &djob.JobPhase{Name: "submission", Resources: []string{"bus"}}})
	change(djob.JobControlChange{ExpectedRevision: 2, Resume: true})
	resource := func(id string) *db.JobResource {
		t.Helper()
		r, err := b.GetJobResource(id)
		require.NoError(t, err)
		return r
	}
	var calls []string
	var closed []string
	reg := Registry{Handlers: map[Version]Handler{{Name: "job", Version: "1"}: releaseAfterSubmission},
		Drivers: map[Version]DriverFactory{{Name: "test", Version: "1"}: func(run db.JobRun) (Driver, error) {
			return &testDriver{execute: func(_ context.Context, a Action) Effect {
				calls = append(calls, a.Operation)
				want := "bus"
				if a.Operation == "read" {
					want = "lane"
				}
				require.Equal(t, []string{want, "resource"}, run.Resources)
				require.Equal(t, a.AttemptID, resource("resource").AttemptID)
				require.Equal(t, a.AttemptID, resource(want).AttemptID)
				return Effect{Status: db.EffectSucceeded, Data: a.Input}
			}, quiet: func(context.Context) error {
				require.Equal(t, run.AttemptID, resource("resource").AttemptID)
				return nil
			}, close: func(context.Context) error {
				closed = append(closed, run.AttemptID)
				return nil
			}}, nil
		}}}

	// Commit a pause after the driver closes, before the release reaches
	// consensus. Lose the first release acknowledgement as well.
	attempts := 0
	fault := &faultBackend{testBackend: b, before: func(_ context.Context, c db.StateCommand) error {
		if a := c.Job.Advance; a != nil && a.ReleaseOnWait {
			attempts++
			if attempts == 1 {
				require.Equal(t, []string{a.AttemptID}, closed)
				require.Equal(t, a.AttemptID, resource("bus").AttemptID)
				change(djob.JobControlChange{ExpectedRevision: 3, Pause: true})
			}
		}
		return nil
	}, after: func(c db.StateCommand, _ *db.StateResult) error {
		if a := c.Job.Advance; a != nil && a.ReleaseOnWait && attempts == 1 {
			return context.DeadlineExceeded
		}
		return nil
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	out, err := worker(t, fault, Config{}, reg).Execute(ctx, "t", "r")
	require.NoError(t, err)
	require.True(t, out.Yielded)
	require.Equal(t, 2, attempts)
	require.Equal(t, db.JobPaused, out.Run.Status)
	require.Empty(t, out.Run.OwnerID)
	require.Equal(t, "report", out.Run.WaitKey)
	require.False(t, out.Run.WakeAt.IsZero())
	require.Equal(t, []string{"submit"}, calls)
	b.restart(t)
	require.Equal(t, db.ResourceAvailable, resource("resource").State)
	require.Equal(t, db.ResourceAvailable, resource("bus").State)
	ch, err := b.GetChannel("bus")
	require.NoError(t, err)
	require.Equal(t, db.ChannelAvailable, ch.State)
	claim := func(id string) db.JobOwner {
		t.Helper()
		prepare(t, b, "other", id, id, "", []string{id})
		launch(t, b, "other", id, id)
		owner := db.JobOwner{TenantID: "other", RunID: id, OwnerID: "other-" + id, AttemptID: "hold-" + id}
		state(t, b, db.JobCommand{Claim: &db.ClaimJob{JobOwner: owner, LeaseUntil: time.Now().UTC().Add(time.Minute)}})
		return owner
	}
	bus := claim("bus")
	holder := claim("resource")
	// The phase can be replaced while another tenant owns its former bus.
	next := change(djob.JobControlChange{ExpectedRevision: 4, Phase: &djob.JobPhase{Name: "lookup", Resources: []string{"lane"}}})
	require.Equal(t, []string{"lane", "resource"}, next.Resources)
	state(t, b, db.JobCommand{Signal: &db.SignalJob{TenantID: "t", RunID: "r", EventID: "completed", Key: "report", Data: []byte("42")}})
	grant("lane", 1, false)
	resumed := change(djob.JobControlChange{ExpectedRevision: 5, Resume: true})
	require.Equal(t, db.JobReady, resumed.Status)
	w := worker(t, b, Config{}, reg)
	_, err = w.Execute(ctx, "t", "r")
	require.ErrorContains(t, err, "resource_denied")
	grant("lane", 2, true)
	_, err = w.Execute(ctx, "t", "r")
	require.ErrorContains(t, err, "resource_busy")
	require.Equal(t, db.ResourceAvailable, resource("lane").State)
	require.Zero(t, resource("lane").Epoch)
	require.Equal(t, []string{"submit"}, calls)
	state(t, b, db.JobCommand{Advance: &db.AdvanceJob{JobOwner: holder, Kind: db.JobComplete, Status: db.JobSucceeded, Quiescent: true}})
	out, err = w.Execute(ctx, "t", "r")
	require.NoError(t, err)
	require.Equal(t, db.JobSucceeded, out.Run.Status)
	require.Equal(t, []byte("42"), out.Run.Result)
	require.Equal(t, []string{"submit", "read"}, calls)
	require.Len(t, closed, 2)
	require.NotEqual(t, closed[0], closed[1])
	require.Equal(t, bus.AttemptID, resource("bus").AttemptID)
	require.Equal(t, db.ResourceAvailable, resource("lane").State)
	require.Equal(t, db.ResourceAvailable, resource("resource").State)
}

func TestPhaseReleaseCleanupFailureKeepsResourceBlocked(t *testing.T) {
	for _, failure := range []string{"quiesce", "close"} {
		t.Run(failure, func(t *testing.T) {
			b := newBackend(t)
			setupAction(t, b, true)
			var steps []string
			record := func(step string) error {
				steps = append(steps, step)
				if step == failure {
					return errors.New("cleanup failed")
				}
				return nil
			}
			reg := Registry{Handlers: map[Version]Handler{{Name: "job", Version: "1"}: releaseAfterSubmission},
				Drivers: map[Version]DriverFactory{{Name: "test", Version: "1"}: func(db.JobRun) (Driver, error) {
					return &testDriver{execute: func(context.Context, Action) Effect { return Effect{Status: db.EffectSucceeded, Data: []byte("known")} },
						quiet: func(context.Context) error { return record("quiesce") }, close: func(context.Context) error { return record("close") }}, nil
				}}}
			out, err := worker(t, b, Config{}, reg).Execute(t.Context(), "t", "r")
			require.NoError(t, err)
			require.Equal(t, db.JobUnknown, out.Run.Status)
			require.Empty(t, out.Run.WaitKey)
			require.Equal(t, []string{"quiesce", "close"}, steps)
			b.restart(t)
			res, err := b.GetJobResource("resource")
			require.NoError(t, err)
			require.Equal(t, db.ResourceBlocked, res.State)
			a, err := b.GetJobAction("t", "r", 1)
			require.NoError(t, err)
			require.Equal(t, db.EffectSucceeded, a.Status)
			require.Equal(t, []byte("known"), a.Result)
		})
	}
}
