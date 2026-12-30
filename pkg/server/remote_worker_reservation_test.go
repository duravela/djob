package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/db"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/duravela/djob/sdk/go/handlers"
	"github.com/duravela/djob/sdk/go/worker"
	"github.com/stretchr/testify/require"
)

// Each worker gets its own driver. Only the provider's operation survives.
type remoteExport struct {
	offlineSession
	quiesced, closed atomic.Int32
	quiesceErr       error
}

func (d *remoteExport) Quiesce(context.Context) error { d.quiesced.Add(1); return d.quiesceErr }
func (d *remoteExport) Close(context.Context) error   { d.closed.Add(1); return nil }

func (driver *remoteExport) registry(p *offlineProvider) djob.Registry {
	driver.offlineSession = offlineSession{p}
	r := handlers.Builtins()
	r.Drivers[djob.Version{Name: "device", Version: "1"}] = func(run djob.JobRun) (djob.Driver, error) {
		if run.Reservation != nil || run.Definition.ReservationProfile || run.Lifecycle != nil {
			return nil, errors.New("controller-only state leaked to driver")
		}
		return driver, nil
	}
	return r
}

func remoteReservationAPI(t *testing.T) (*Server, *http.Client) {
	t.Helper()
	s, c := workerAPI(t, func(cfg *Config) {
		cfg.JobWorker.LeaseDuration = 10 * time.Second
		cfg.JobWorker.SafetyMargin = 2 * time.Second
		cfg.JobWorker.RenewInterval = 500 * time.Millisecond
		cfg.JobWorker.CommitTimeout = time.Second
		cfg.RemoteWorkers.IdleTimeout = 5 * time.Second
	})
	require.Nil(t, s.jobDispatcher)
	remotePrepare(t, s)
	input, err := json.Marshal(handlers.OperationInput{Timeout: time.Hour, Payload: []byte("export"), ReserveOnWait: true})
	require.NoError(t, err)
	remoteSeed(t, s,
		db.JobCommand{PutResource: &db.PutJobResource{ExpectedRevision: 1, Spec: db.ResourceSpec{ID: "bus", Duplex: "none", Capacity: 1}}},
		db.JobCommand{PutDefinition: &db.PutJobDefinition{Definition: db.JobDefinition{
			TenantID: "alpha", ID: "export", Runtime: db.StepRuntime, Handler: "operation", HandlerVersion: "1", BindingID: "device", Input: input,
		}}},
	)
	return s, c
}

func TestRemoteWorkerReservationSurvivesWorkerReplacement(t *testing.T) {
	s, c := remoteReservationAPI(t)
	resource := func() *db.JobResource {
		t.Helper()
		r, err := s.application.Store.GetJobResource("bus")
		require.NoError(t, err)
		return r
	}
	attempt := func(id string) *db.JobAttempt {
		t.Helper()
		record, err := s.application.Store.GetJobRecord(db.JobRecordQuery{Kind: db.JobAttemptRecord, TenantID: "alpha", RunID: "report", ID: id})
		require.NoError(t, err)
		require.NotNil(t, record.Attempt)
		return record.Attempt
	}

	p := &offlineProvider{}
	first, second := &remoteExport{}, &remoteExport{}
	stop, done := runRemoteWorker(t, s, c, "alpha", first.registry(p), func(cfg *worker.Config) {
		cfg.DrainTimeout = 5 * time.Second
	})
	remoteLaunch(t, s, "alpha", "export", "report")
	waiting := remoteState(t, s, "alpha", "report", db.JobWaiting)
	require.NotNil(t, waiting.Reservation)
	require.Equal(t, "export-17", waiting.Reservation.OperationID)
	require.Equal(t, []uint64{1}, waiting.Reservation.Epochs)
	require.Empty(t, waiting.OwnerID)
	require.Empty(t, waiting.AttemptID)
	require.True(t, waiting.LeaseUntil.IsZero())
	require.EqualValues(t, 1, first.quiesced.Load())
	require.EqualValues(t, 1, first.closed.Load())
	original := attempt(waiting.LastAttemptID)
	require.Equal(t, db.JobWaiting, original.Status)
	require.Contains(t, original.OwnerID, "/alpha-device/")

	// The same single-conversation worker can finish other work and shut
	// down completely while the provider still occupies the only slot.
	remoteLaunch(t, s, "alpha", "compute", "independent")
	remoteState(t, s, "alpha", "independent", db.JobSucceeded)
	stop()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(6 * time.Second):
		t.Fatal("original worker did not drain")
	}
	beta := &remoteDevice{}
	runRemoteWorker(t, s, c, "beta", remoteRegistry(beta))
	remoteLaunch(t, s, "beta", "invoke", "contender")
	remoteLaunch(t, s, "beta", "compute", "independent")
	remoteState(t, s, "beta", "independent", db.JobSucceeded)
	remoteState(t, s, "beta", "contender", db.JobReady)
	require.Zero(t, beta.calls.Load())
	slot := resource()
	require.Equal(t, db.ResourceReserved, slot.State)
	require.Equal(t, original.ID, slot.AttemptID)
	require.Empty(t, slot.OwnerID)
	require.True(t, slot.LeaseUntil.IsZero())
	require.False(t, slot.CanClaim())

	// A notification received with no alpha worker confers no authority.
	// An existing operation can drain under maintenance on a new worker.
	remoteSeed(t, s,
		db.JobCommand{SetMaintenance: &db.SetResourceMaintenance{ResourceID: "bus", ExpectedRevision: 2, Hold: true, Actor: "operator", Reason: "drain"}},
		db.JobCommand{Signal: &db.SignalJob{TenantID: "alpha", RunID: "report", EventID: "hint", Key: handlers.OperationKey("export-17")}},
	)
	ready := remoteState(t, s, "alpha", "report", db.JobReady)
	require.Equal(t, waiting.Reservation, ready.Reservation)
	require.Empty(t, ready.OwnerID)
	require.Zero(t, p.observed.Load())
	runRemoteWorker(t, s, c, "alpha", second.registry(p), func(cfg *worker.Config) {
		cfg.WorkerID = "replacement"
	})
	finished := remoteState(t, s, "alpha", "report", db.JobSucceeded)
	require.Nil(t, finished.Reservation)
	require.Equal(t, []byte("done"), finished.Result)
	require.EqualValues(t, 2, finished.AttemptCount)
	require.EqualValues(t, 2, finished.ActionCount)
	require.NotEqual(t, original.ID, finished.LastAttemptID)
	require.Contains(t, attempt(finished.LastAttemptID).OwnerID, "/replacement/")
	require.EqualValues(t, 1, second.quiesced.Load())
	require.EqualValues(t, 1, second.closed.Load())
	require.EqualValues(t, 1, p.submitted.Load())
	require.EqualValues(t, 1, p.observed.Load())
	require.Zero(t, p.unexpected.Load())
	drained := resource()
	require.Equal(t, db.ResourceAvailable, drained.State)
	require.EqualValues(t, 1, drained.Epoch, "reattachment must reuse the original slot")
	require.NotNil(t, drained.Maintenance)
	require.Zero(t, beta.calls.Load())
	remoteSeed(t, s, db.JobCommand{SetMaintenance: &db.SetResourceMaintenance{ResourceID: "bus", ExpectedRevision: 3, Actor: "operator", Reason: "reopen"}})
	remoteState(t, s, "beta", "contender", db.JobSucceeded)
	require.EqualValues(t, 1, beta.calls.Load())
	require.EqualValues(t, 2, resource().Epoch)
}

func TestRemoteWorkerReservationRequiresConfirmedQuiescence(t *testing.T) {
	s, c := remoteReservationAPI(t)
	p := &offlineProvider{}
	driver := &remoteExport{quiesceErr: errors.New("quiescence unconfirmed")}
	runRemoteWorker(t, s, c, "alpha", driver.registry(p))
	remoteLaunch(t, s, "alpha", "export", "report")
	run := remoteState(t, s, "alpha", "report", db.JobUnknown)
	require.Nil(t, run.Reservation)
	require.Empty(t, run.OwnerID)
	require.Contains(t, run.Error, driver.quiesceErr.Error())
	require.EqualValues(t, 1, driver.quiesced.Load())
	require.EqualValues(t, 1, driver.closed.Load())
	require.EqualValues(t, 1, p.submitted.Load())
	require.Zero(t, p.observed.Load())

	// The driver reported acceptance. A successful Close alone cannot
	// transfer that operation to a new worker or release it to another tenant.
	action, err := s.application.Store.GetJobAction("alpha", "report", 1)
	require.NoError(t, err)
	require.Equal(t, db.EffectSucceeded, action.Status)
	require.Equal(t, "submit", action.Operation)
	slot, err := s.application.Store.GetJobResource("bus")
	require.NoError(t, err)
	require.Equal(t, db.ResourceBlocked, slot.State)
	require.Equal(t, run.LastAttemptID, slot.AttemptID)
	require.False(t, slot.CanClaim())
}
