package jobs

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/db"
	"github.com/stretchr/testify/require"
)

func TestResourcePoolWorkerBurstAndDrain(t *testing.T) {
	const burst, capacity = 12, 2
	b := newBackend(t)
	state(t, b, db.JobCommand{PutTenant: &db.PutJobTenant{Tenant: db.JobTenant{ID: "t"}}})
	state(t, b, db.JobCommand{PutBinding: &db.PutJobBinding{Binding: db.JobBinding{TenantID: "t", ID: "backend", Driver: "test", DriverVersion: "1"}}})
	state(t, b, db.JobCommand{PutResource: &db.PutJobResource{Spec: db.ResourceSpec{ID: "pool", Duplex: "none", Capacity: capacity}}})
	prepare(t, b, "t", "group", "job", "backend", []string{"pool"})
	for i := range burst {
		launch(t, b, "t", "job", fmt.Sprint(i))
	}

	// All workers race a claim after reading an unclaimed run. Keep every
	// authorized driver in its operation until all contenders have answered.
	ready := make(chan struct{})
	start := make(chan struct{})
	backend := &faultBackend{testBackend: b, before: func(ctx context.Context, c db.StateCommand) error {
		if c.Job.Claim != nil {
			select {
			case <-start:
				return nil
			case ready <- struct{}{}:
			case <-ctx.Done():
				return ctx.Err()
			}
			select {
			case <-start:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}}
	var actions atomic.Int32
	entered := make(chan struct{}, burst)
	drain := make(chan struct{})
	driver := func(db.JobRun) (Driver, error) {
		return &testDriver{execute: func(ctx context.Context, _ Action) Effect {
			n := actions.Add(1)
			entered <- struct{}{}
			select {
			case <-ctx.Done():
				return Effect{Status: db.EffectUnknown}
			case <-drain:
			}
			if n == 1 {
				return Effect{Status: db.EffectUnknown}
			}
			return Effect{Status: db.EffectSucceeded}
		}}, nil
	}
	registry := Registry{Handlers: map[Version]Handler{{Name: "job", Version: "1"}: oneAction},
		Drivers: map[Version]DriverFactory{{Name: "test", Version: "1"}: driver}}
	cfg := Config{LeaseDuration: time.Minute, CommitTimeout: 10 * time.Second, OperationTimeout: 20 * time.Second}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	type reply struct {
		id     string
		result Result
		err    error
	}
	done := make(chan reply, burst)
	var wg sync.WaitGroup
	defer func() {
		cancel()
		wg.Wait()
	}()
	for i := range burst {
		w, id := worker(t, backend, cfg, registry), fmt.Sprint(i)
		wg.Go(func() {
			for {
				result, err := w.Execute(ctx, "t", id)
				var denied *db.CommandRejection
				// Proposal order can disagree with wall-clock order. A fresh
				// proposal after a rejected stale claim has no prior effects.
				if errors.As(err, &denied) && denied.Code == "stale_time" && ctx.Err() == nil {
					continue
				}
				done <- reply{id, result, err}
				return
			}
		})
	}
	for range burst {
		select {
		case <-ready:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(start)
	var retry string
	for range burst {
		select {
		case <-entered:
		case r := <-done:
			require.ErrorContains(t, r.err, "resource_busy")
			retry = r.id
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	require.EqualValues(t, capacity, actions.Load())
	require.NotEmpty(t, retry)
	read := func() *db.JobResource {
		r, err := b.GetJobResource("pool")
		require.NoError(t, err)
		return r
	}
	require.Len(t, read().Allocations, capacity)
	gate := func(revision uint64, hold bool) {
		state(t, b, db.JobCommand{SetMaintenance: &db.SetResourceMaintenance{
			ResourceID: "pool", ExpectedRevision: revision, Hold: hold, Actor: "operator", Reason: "service window",
		}})
	}
	gate(1, true)
	close(drain)
	wg.Wait()
	var statuses []db.JobStatus
	for range capacity {
		r := <-done
		require.NoError(t, r.err)
		statuses = append(statuses, r.result.Run.Status)
	}
	require.ElementsMatch(t, []db.JobStatus{db.JobSucceeded, db.JobUnknown}, statuses)
	b.restart(t)
	p := read()
	require.Len(t, p.Allocations, 1)
	require.Equal(t, db.ResourceBlocked, p.Allocations[0].State)
	require.NotNil(t, p.Maintenance)
	w := worker(t, b, cfg, registry)
	_, err := w.Execute(ctx, "t", retry)
	require.ErrorContains(t, err, "resource_busy")
	gate(2, false)
	result, err := w.Execute(ctx, "t", retry)
	require.NoError(t, err)
	require.Equal(t, db.JobSucceeded, result.Run.Status)
	require.Equal(t, p.Allocations, read().Allocations)
	require.EqualValues(t, capacity+1, actions.Load())
}
