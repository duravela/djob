package jobs

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/db"
	"github.com/stretchr/testify/require"
)

func rateWorkerFixture(t *testing.T, policy db.ResourceRatePolicy, handler Handler, calls *atomic.Int32) (*testBackend, Registry) {
	t.Helper()
	b := newBackend(t)
	state(t, b, db.JobCommand{PutTenant: &db.PutJobTenant{Tenant: db.JobTenant{ID: "t"}}})
	state(t, b, db.JobCommand{PutBinding: &db.PutJobBinding{Binding: db.JobBinding{TenantID: "t", ID: "backend", Driver: "test", DriverVersion: "1"}}})
	state(t, b, db.JobCommand{PutResource: &db.PutJobResource{Spec: db.ResourceSpec{ID: "pool", Duplex: "none", Capacity: 4}}})
	state(t, b, db.JobCommand{SetRate: &db.SetResourceRate{ResourceID: "pool", ExpectedRevision: 1, Actor: "ops", Reason: "service budget", Policy: policy}})
	prepare(t, b, "t", "g", "job", "backend", []string{"pool"})
	launch(t, b, "t", "job", "r")
	reg := Registry{Handlers: map[Version]Handler{{Name: "job", Version: "1"}: handler}, Drivers: map[Version]DriverFactory{{Name: "test", Version: "1"}: func(db.JobRun) (Driver, error) {
		return &testDriver{execute: func(context.Context, Action) Effect { calls.Add(1); return Effect{Status: db.EffectSucceeded} }}, nil
	}}}
	return b, reg
}

func TestResourceRateWorkerActionDeferral(t *testing.T) {
	for _, stop := range []bool{false, true} {
		t.Run(map[bool]string{false: "resume", true: "cancel"}[stop], func(t *testing.T) {
			interval := 350 * time.Millisecond
			if stop {
				interval = time.Hour
			}
			var calls atomic.Int32
			b, reg := rateWorkerFixture(t, db.ResourceRatePolicy{ActionInterval: interval, ActionBurst: 1}, func(v View) (Decision, error) {
				if v.Run.ActionCount == 2 {
					return Decision{Kind: db.JobComplete, Status: db.JobSucceeded}, nil
				}
				return Decision{Kind: db.JobDoAction, Operation: "do", State: []byte("immutable")}, nil
			}, &calls)
			w := worker(t, b, Config{PollInterval: 2 * time.Millisecond}, reg)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() { _, err := w.Execute(ctx, "t", "r"); done <- err }()
			proposals := func() int {
				b.mu.Lock()
				defer b.mu.Unlock()
				n := 0
				for _, c := range b.commands {
					if c.Job != nil && c.Job.Advance != nil && c.Job.Advance.Kind == db.JobDoAction {
						n++
					}
				}
				return n
			}
			if stop {
				require.Eventually(t, func() bool { return proposals() >= 2 }, 2*time.Second, 2*time.Millisecond)
				require.Equal(t, int32(1), calls.Load())
				state(t, b, db.JobCommand{Cancel: &db.CancelJob{TenantID: "t", RunID: "r", Reason: "stop while throttled"}})
			}
			require.NoError(t, <-done)
			run, err := b.GetJobRun("t", "r")
			require.NoError(t, err)
			if stop {
				require.Equal(t, db.JobCancelled, run.Status)
				require.Equal(t, 2, proposals())
				require.Equal(t, int32(1), calls.Load())
				return
			}
			require.Equal(t, db.JobSucceeded, run.Status)
			require.Equal(t, int32(2), calls.Load())
			require.LessOrEqual(t, proposals(), 3)
			a, err := b.GetJobAction("t", "r", 1)
			require.NoError(t, err)
			z, err := b.GetJobAction("t", "r", 2)
			require.NoError(t, err)
			require.GreaterOrEqual(t, z.AuthorizedAt.Sub(a.AuthorizedAt), interval)
		})
	}
}

func TestResourceRateDispatcherWakesWithoutBusyLoop(t *testing.T) {
	const interval = 400 * time.Millisecond
	var calls atomic.Int32
	b, reg := rateWorkerFixture(t, db.ResourceRatePolicy{ClaimInterval: interval, ClaimBurst: 1}, oneAction, &calls)
	_, err := worker(t, b, Config{}, reg).Execute(t.Context(), "t", "r")
	require.NoError(t, err)
	launch(t, b, "t", "job", "next")
	d, err := NewDispatcher(b, DispatchConfig{PollInterval: time.Hour}, Config{}, reg)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	defer func() { cancel(); require.ErrorIs(t, <-done, context.Canceled) }()
	require.Eventually(t, func() bool { r, err := b.GetJobRun("t", "next"); return err == nil && r.Status == db.JobSucceeded }, 4*time.Second, 5*time.Millisecond)
	require.Equal(t, int32(2), calls.Load())
	b.mu.Lock()
	defer b.mu.Unlock()
	var claims []time.Time
	for _, c := range b.commands {
		if c.Job != nil && c.Job.Claim != nil {
			claims = append(claims, c.At)
		}
	}
	require.Len(t, claims, 2)
	require.GreaterOrEqual(t, claims[1].Sub(claims[0]), interval)
}

func TestResourceRateClaimRaceDoesNotMaskPolicyClear(t *testing.T) {
	var calls atomic.Int32
	b, reg := rateWorkerFixture(t, db.ResourceRatePolicy{ClaimInterval: time.Hour, ClaimBurst: 1}, oneAction, &calls)
	page, err := b.ListDispatchJobs(nil, 1, nil)
	require.NoError(t, err)
	require.Len(t, page.Entries, 1)
	launch(t, b, "t", "job", "other")
	_, err = worker(t, b, Config{}, reg).Execute(t.Context(), "t", "other")
	require.NoError(t, err)
	stale := &contentionBackend{testBackend: b, stale: &page}
	d, err := NewDispatcher(stale, DispatchConfig{PollInterval: 10 * time.Millisecond}, Config{}, reg)
	require.NoError(t, err)
	defer func() { require.NoError(t, d.Close(context.Background())) }()
	started, err := d.Tick(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, started)
	require.Eventually(t, func() bool { return d.Active() == 0 }, 2*time.Second, time.Millisecond)
	require.Equal(t, int32(1), calls.Load())
	stale.stale = nil
	state(t, b, db.JobCommand{SetRate: &db.SetResourceRate{ResourceID: "pool", ExpectedRevision: 2, Actor: "ops", Reason: "service has recovered"}})
	require.Eventually(t, func() bool {
		_, err := d.Tick(t.Context())
		r, e := b.GetJobRun("t", "r")
		return err == nil && e == nil && r.Status == db.JobSucceeded
	}, 3*time.Second, 10*time.Millisecond)
	require.Equal(t, int32(2), calls.Load())
}
