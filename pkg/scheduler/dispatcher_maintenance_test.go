package scheduler

import (
	"fmt"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/db"
	"github.com/duravela/djob/pkg/executor"
	"github.com/duravela/djob/pkg/executor/fake"
	"github.com/stretchr/testify/require"
)

func registerGatewayResource(f *runtimeFixture, channel string) {
	f.state(db.StateCommand{Job: &db.JobCommand{PutResource: &db.PutJobResource{
		Spec: db.ResourceSpec{ID: "a", ChannelID: channel, Capacity: 1, Duplex: "half"},
	}}})
}

func gatewayMaintenance(f *runtimeFixture, revision uint64, hold bool) {
	f.state(db.StateCommand{Job: &db.JobCommand{SetMaintenance: &db.SetResourceMaintenance{
		ResourceID: "a", ExpectedRevision: revision, Hold: hold, Actor: "operator", Reason: "service window",
	}}})
}

// Count actual proposals, including rejected ones. Successful transport calls
// alone cannot detect an unbounded stream of durable refusal receipts.
func gatewayAdmissions(f *runtimeFixture) int {
	f.backend.mu.Lock()
	defer f.backend.mu.Unlock()
	n := 0
	for _, c := range f.backend.commands {
		if c.Acquire != nil && c.Acquire.ChannelID == "a" || c.Claim != nil && c.Claim.ChannelID == "a" {
			n++
		}
	}
	return n
}

func TestDispatcherMaintenanceSkipsHeldGatewayWithoutReceiptChurn(t *testing.T) {
	for _, limit := range []int{128, 1} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			f := newRuntime(t, fake.Options{}, "a", "b")
			registerGatewayResource(f, "a")
			gatewayMaintenance(f, 1, true)
			f.ready("a-first", "a")
			f.ready("b-first", "b")
			d := f.dispatcher(1, limit)
			// With a one-row page, the first tick sees only the held gateway.
			if limit == 1 {
				require.Zero(t, tick(t, d))
			}
			require.Equal(t, 1, tick(t, d), "an unrelated gateway must get the opening")
			finish(t, gatewayCall(t, f.gateways["b"]))
			settle(t, d)
			for range 20 {
				require.Zero(t, tick(t, d))
			}
			require.Zero(t, gatewayAdmissions(f))
			require.Zero(t, f.gateways["a"].Stats().Started)
			a, err := f.backend.GetRun("a-first")
			require.NoError(t, err)
			require.Equal(t, db.RunReady, a.State)
			require.Zero(t, a.AttemptCount)
			gatewayMaintenance(f, 2, false)
			require.Eventually(t, func() bool { return tick(t, d) == 1 }, time.Second, time.Millisecond)
			finish(t, gatewayCall(t, f.gateways["a"]))
			settle(t, d)
			require.Equal(t, 2, gatewayAdmissions(f), "one acquisition and one claim after reopen")
		})
	}
}

func TestDispatcherMaintenanceDrainsInFlightAndSkipsIdleClaim(t *testing.T) {
	f := newRuntime(t, fake.Options{}, "a")
	registerGatewayResource(f, "a")
	f.ready("current", "a")
	d := f.dispatcher(1, 128)
	d.cfg.SharedIdleTimeout = time.Hour
	require.Equal(t, 1, tick(t, d))
	call := gatewayCall(t, f.gateways["a"])
	gatewayMaintenance(f, 1, true)
	f.ready("queued", "a")
	finish(t, call)
	settle(t, d)
	done, err := f.backend.GetRun("current")
	require.NoError(t, err)
	require.Equal(t, db.RunSucceeded, done.State)
	for range 20 {
		require.Zero(t, tick(t, d))
	}
	require.Equal(t, 2, gatewayAdmissions(f))
	d.mu.Lock()
	d.workers["a"].lastUsed = time.Now().Add(-2 * time.Hour)
	d.mu.Unlock()
	require.Zero(t, tick(t, d))
	channel, err := f.backend.GetChannel("a")
	require.NoError(t, err)
	require.Equal(t, db.ChannelAvailable, channel.State, "idle owner can still drain")
	require.Equal(t, 2, gatewayAdmissions(f))
}

type maintenanceRaceBackend struct {
	*runtimeBackend
	beforeReturn func()
}

func (b *maintenanceRaceBackend) GetJobResource(id string) (*db.JobResource, error) {
	r, err := b.runtimeBackend.GetJobResource(id)
	if b.beforeReturn != nil {
		b.beforeReturn()
		b.beforeReturn = nil
	}
	return r, err
}

func TestDispatcherMaintenanceRacingDiscoveryIsCheckedAtCommit(t *testing.T) {
	f := newRuntime(t, fake.Options{}, "a")
	registerGatewayResource(f, "a")
	f.ready("queued", "a")
	d := f.dispatcher(1, 128)
	d.backend = &maintenanceRaceBackend{runtimeBackend: f.backend, beforeReturn: func() { gatewayMaintenance(f, 1, true) }}
	require.Zero(t, tick(t, d))
	for range 20 {
		require.Zero(t, tick(t, d))
	}
	require.Equal(t, 1, gatewayAdmissions(f), "only the stale acquisition can reach Raft")
	require.Zero(t, f.gateways["a"].Stats().Started)
}

func TestDispatcherMaintenanceDoesNotMaskExpiredOwner(t *testing.T) {
	f := newRuntime(t, fake.Options{})
	past := time.Now().UTC().Add(-time.Minute)
	ownershipState(t, f.backend, "configure", past, db.StateCommand{Configure: &db.ConfigureChannel{ID: "a", GatewayID: "a", Protocol: "fake", Endpoint: "a:502"}})
	ownershipState(t, f.backend, "acquire", past, db.StateCommand{Acquire: &db.AcquireChannel{ChannelID: "a", OwnerID: "lost", LeaseUntil: past.Add(time.Second)}})
	registerGatewayResource(f, "a")
	gatewayMaintenance(f, 1, true)
	f.ready("queued", "a")
	d := f.dispatcher(1, 128)
	n, err := d.Tick(t.Context())
	require.ErrorIs(t, err, executor.ErrOwnershipLost)
	require.Zero(t, n)
	channel, err := f.backend.GetChannel("a")
	require.NoError(t, err)
	require.Equal(t, db.ChannelBlocked, channel.State)
	require.Equal(t, 1, gatewayAdmissions(f))
}

func TestDispatcherMaintenanceIgnoresUnlinkedNamesake(t *testing.T) {
	f := newRuntime(t, fake.Options{}, "a")
	registerGatewayResource(f, "")
	gatewayMaintenance(f, 1, true)
	f.ready("queued", "a")
	d := f.dispatcher(1, 128)
	require.Equal(t, 1, tick(t, d))
	finish(t, gatewayCall(t, f.gateways["a"]))
	settle(t, d)
}
