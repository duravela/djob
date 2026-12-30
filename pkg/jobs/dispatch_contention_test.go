package jobs

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/db"
	"github.com/stretchr/testify/require"
)

type contentionBackend struct {
	*testBackend
	scanned  chan struct{}
	released chan struct{}
	stale    *db.JobRecordPage
}

func (b *contentionBackend) JobResourceChanges() <-chan struct{} { return b.released }

func (b *contentionBackend) ListDispatchJobs(after []byte, n int, skip []string) (db.JobRecordPage, error) {
	if b.stale != nil {
		return *b.stale, nil
	}
	page, err := b.testBackend.ListDispatchJobs(after, n, skip)
	select {
	case b.scanned <- struct{}{}:
	default:
	}
	return page, err
}

func (b *contentionBackend) ProposeStateCommand(ctx context.Context, c db.StateCommand) (db.StateResult, error) {
	c.JobObservedAt = time.Now().UTC()
	return b.testBackend.ProposeStateCommand(ctx, c)
}

func contentionFixture(t *testing.T, stale bool) (*contentionBackend, *Dispatcher, db.JobOwner) {
	t.Helper()
	b := &contentionBackend{testBackend: newBackend(t), scanned: make(chan struct{}, 1), released: make(chan struct{}, 1)}
	setupAction(t, b.testBackend, true)
	state(t, b, db.JobCommand{Cancel: &db.CancelJob{TenantID: "t", RunID: "r", Reason: "setup"}})
	launch(t, b, "t", "job", "waiter")
	if stale {
		page, err := b.ListDispatchJobs(nil, 1, nil)
		require.NoError(t, err)
		require.Len(t, page.Entries, 1)
		b.stale = &page
	}
	launch(t, b, "t", "job", "holder")
	owner := db.JobOwner{TenantID: "t", RunID: "holder", AttemptID: "one", OwnerID: "holder"}
	state(t, b, db.JobCommand{Claim: &db.ClaimJob{JobOwner: owner, LeaseUntil: time.Now().UTC().Add(time.Minute)}})
	reg := Registry{Handlers: map[Version]Handler{{Name: "job", Version: "1"}: oneAction}, Drivers: map[Version]DriverFactory{{Name: "test", Version: "1"}: func(db.JobRun) (Driver, error) {
		return &testDriver{execute: func(context.Context, Action) Effect { return Effect{Status: db.EffectSucceeded} }}, nil
	}}}
	d, err := NewDispatcher(b, DispatchConfig{PollInterval: time.Hour, ScanLimit: 2, MaxConcurrent: 1}, Config{}, reg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, d.Close(context.Background())) })
	return b, d, owner
}

func TestDispatchBusyTicksDoNotWriteReceiptsAndReleaseWakesWaiter(t *testing.T) {
	b, d, owner := contentionFixture(t, false)
	index := b.LastAppliedIndex()
	for range 10 {
		n, err := d.Tick(t.Context())
		require.NoError(t, err)
		require.Zero(t, n)
	}
	require.Equal(t, index, b.LastAppliedIndex())
	b.restart(t)
	run, err := b.GetJobRun("t", "waiter")
	require.NoError(t, err)
	require.NotNil(t, run.Lifecycle)
	require.Zero(t, run.AttemptCount)
	<-b.scanned
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	select {
	case <-b.scanned:
	case <-time.After(5 * time.Second):
		t.Fatal("no scan")
	}
	state(t, b, db.JobCommand{Advance: &db.AdvanceJob{JobOwner: owner, Kind: db.JobComplete, Status: db.JobSucceeded, Quiescent: true}})
	b.released <- struct{}{}
	require.Eventually(t, func() bool {
		r, e := b.GetJobRun("t", "waiter")
		return e == nil && r.Status == db.JobSucceeded && r.AttemptCount == 1
	}, 5*time.Second, 5*time.Millisecond)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
}

func TestDispatchStaleDiscoveryBackoffIsBounded(t *testing.T) {
	b, d, _ := contentionFixture(t, true)
	index := b.LastAppliedIndex()
	n, err := d.Tick(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Eventually(t, func() bool { return d.Active() == 0 }, time.Second, time.Millisecond)
	for range 10 {
		n, err = d.Tick(t.Context())
		require.NoError(t, err)
		require.Zero(t, n)
	}
	require.Equal(t, index+1, b.LastAppliedIndex())
	key := dispatchKey{"t", "waiter"}
	d.mu.Lock()
	defer d.mu.Unlock()
	require.Positive(t, d.retries[key].delay)
	for range 10 {
		d.retryClaim(key, time.Now())
	}
	require.Equal(t, maxClaimBackoff, d.retries[key].delay)
	for i := range 50 {
		d.retryClaim(dispatchKey{"t", fmt.Sprint(i)}, time.Now())
	}
	require.LessOrEqual(t, len(d.retries), d.cfg.MaxConcurrent+d.cfg.ScanLimit)
}

func TestDispatchReleaseDuringBackoffDoesNotWaitForPoll(t *testing.T) {
	b, d, owner := contentionFixture(t, true)
	n, err := d.Tick(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Eventually(t, func() bool { return d.Active() == 0 }, time.Second, time.Millisecond)
	// The stale claim was rejected. Fresh discovery will now see the release.
	b.stale = nil
	state(t, b, db.JobCommand{Advance: &db.AdvanceJob{JobOwner: owner, Kind: db.JobComplete, Status: db.JobSucceeded, Quiescent: true}})
	b.released <- struct{}{}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	require.Eventually(t, func() bool {
		r, e := b.GetJobRun("t", "waiter")
		return e == nil && r.Status == db.JobSucceeded && r.AttemptCount == 1
	}, 10*time.Second, 10*time.Millisecond)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
}

// A current discovery page can rule out a revoked grant before Raft.
// The state machine must still check any racing claim on a stale page.
func TestDispatchRevokedGrantSkipsDispatchWithoutWriting(t *testing.T) {
	b, d, owner := contentionFixture(t, false)
	state(t, b, db.JobCommand{Advance: &db.AdvanceJob{JobOwner: owner, Kind: db.JobComplete, Status: db.JobSucceeded, Quiescent: true}})
	setGrant := func(revision uint64, allowed bool) {
		t.Helper()
		state(t, b, db.JobCommand{Grant: &db.PutResourceGrant{ExpectedRevision: revision, Grant: db.ResourceGrant{TenantID: "t", ResourceID: "resource", Allowed: allowed}}})
	}
	setGrant(1, false)
	initial := b.LastAppliedIndex()
	for range 10 {
		_, err := d.Tick(t.Context())
		require.NoError(t, err)
		require.Eventually(t, func() bool { return d.Active() == 0 }, time.Second, time.Millisecond)
	}
	final := b.LastAppliedIndex()
	run, err := b.GetJobRun("t", "waiter")
	require.NoError(t, err)
	require.Zero(t, run.AttemptCount)
	require.Equal(t, db.JobReady, run.Status)
	require.Equal(t, initial, final)
	setGrant(2, true)
	n, err := d.Tick(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Eventually(t, func() bool { return d.Active() == 0 }, time.Second, time.Millisecond)
	run, err = b.GetJobRun("t", "waiter")
	require.NoError(t, err)
	require.Equal(t, db.JobSucceeded, run.Status)
}

func TestDispatchRevocationBetweenDiscoveryAndClaim(t *testing.T) {
	b, d, owner := contentionFixture(t, true)
	state(t, b, db.JobCommand{Advance: &db.AdvanceJob{JobOwner: owner, Kind: db.JobComplete, Status: db.JobSucceeded, Quiescent: true}})
	state(t, b, db.JobCommand{Grant: &db.PutResourceGrant{ExpectedRevision: 1, Grant: db.ResourceGrant{
		TenantID: "t", ResourceID: "resource", Allowed: false,
	}}})
	initial := b.LastAppliedIndex()
	n, err := d.Tick(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Eventually(t, func() bool { return d.Active() == 0 }, time.Second, time.Millisecond)
	for range 10 {
		n, err = d.Tick(t.Context())
		require.NoError(t, err)
		require.Zero(t, n)
	}
	require.Equal(t, initial+1, b.LastAppliedIndex(), "only the stale first claim reached Raft")
	run, err := b.GetJobRun("t", "waiter")
	require.NoError(t, err)
	require.Zero(t, run.AttemptCount)
	require.Equal(t, db.JobReady, run.Status)
	device, err := b.GetJobResource("resource")
	require.NoError(t, err)
	require.Equal(t, db.ResourceAvailable, device.State)
	b.restart(t)
	page, err := b.testBackend.ListDispatchJobs(nil, 2, nil)
	require.NoError(t, err)
	require.Empty(t, page.Entries)
}
