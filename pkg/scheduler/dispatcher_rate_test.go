package scheduler

import (
	"testing"
	"time"

	"github.com/duravela/djob/pkg/db"
	"github.com/duravela/djob/pkg/executor/fake"
	"github.com/stretchr/testify/require"
)

func TestDispatcherGatewayRateSkipsUnavailableLanes(t *testing.T) {
	for _, test := range []struct {
		lane   string
		policy db.ResourceRatePolicy
	}{
		{"claim", db.ResourceRatePolicy{ClaimInterval: time.Minute, ClaimBurst: 1}},
		{"action", db.ResourceRatePolicy{ActionInterval: time.Minute, ActionBurst: 1}},
	} {
		t.Run(test.lane, func(t *testing.T) {
			f := newRuntime(t, fake.Options{}, "a", "b")
			registerGatewayResource(f, "a")
			f.state(db.StateCommand{Job: &db.JobCommand{SetRate: &db.SetResourceRate{
				ResourceID: "a", ExpectedRevision: 1, Actor: "operator", Reason: "service quota", Policy: test.policy,
			}}})
			f.ready("first", "a")
			d := f.dispatcher(1, 128)
			d.cfg.SharedIdleTimeout = time.Hour
			require.Equal(t, 1, tick(t, d))
			finish(t, gatewayCall(t, f.gateways["a"]))
			settle(t, d)
			f.ready("next", "a")
			for range 20 {
				require.Zero(t, tick(t, d))
			}
			require.Equal(t, 2, gatewayAdmissions(f), "the idle executor must not resubmit a throttled claim")
			// Release the idle channel, keeping the budget intact. The blocked
			// row sorts first and must leave this tick's opening for the peer.
			require.NoError(t, d.Close(t.Context()))
			d = f.dispatcher(1, 128)
			f.ready("independent", "b")
			require.Eventually(t, func() bool { return tick(t, d) == 1 }, time.Second, time.Millisecond)
			finish(t, gatewayCall(t, f.gateways["b"]))
			settle(t, d)
			for range 20 {
				require.Zero(t, tick(t, d))
			}
			require.Equal(t, 2, gatewayAdmissions(f), "no ownership or claim proposals while waiting for the rate")
			r, err := f.backend.GetRun("next")
			require.NoError(t, err)
			require.Equal(t, db.RunReady, r.State)
			require.Zero(t, r.AttemptCount)
		})
	}
}

// Simulate a lagged local discovery read without changing replicated state.
type staleGatewayRateBackend struct{ *runtimeBackend }

func (b staleGatewayRateBackend) GetJobResource(id string) (*db.JobResource, error) {
	r, err := b.runtimeBackend.GetJobResource(id)
	if err == nil {
		r.ClaimNextAt = time.Time{}
		r.ActionNextAt = time.Time{}
	}
	return r, err
}

func TestDispatcherGatewayRateStaleReadCannotAuthorizeExchange(t *testing.T) {
	f := newRuntime(t, fake.Options{}, "a")
	registerGatewayResource(f, "a")
	f.state(db.StateCommand{Job: &db.JobCommand{SetRate: &db.SetResourceRate{
		ResourceID: "a", ExpectedRevision: 1, Actor: "operator", Reason: "service quota", Policy: db.ResourceRatePolicy{ActionInterval: time.Minute, ActionBurst: 1},
	}}})
	f.ready("first", "a")
	d := f.dispatcher(1, 128)
	d.cfg.SharedIdleTimeout = time.Hour
	require.Equal(t, 1, tick(t, d))
	finish(t, gatewayCall(t, f.gateways["a"]))
	settle(t, d)
	first, err := f.backend.GetChannel("a")
	require.NoError(t, err)
	f.ready("next", "a")
	d.backend = staleGatewayRateBackend{f.backend}
	require.Eventually(t, func() bool { return tick(t, d) == 1 }, time.Second, time.Millisecond)
	settle(t, d)
	require.Equal(t, 3, gatewayAdmissions(f))
	r, err := f.backend.GetRun("next")
	require.NoError(t, err)
	require.Equal(t, db.RunReady, r.State)
	require.Zero(t, r.AttemptCount)
	require.Equal(t, 1, f.gateways["a"].Stats().Started)
	d.backend = f.backend
	for range 20 {
		require.Zero(t, tick(t, d))
	}
	require.Equal(t, 3, gatewayAdmissions(f))
	same, err := f.backend.GetChannel("a")
	require.NoError(t, err)
	require.Equal(t, db.ChannelOwned, same.State)
	require.Equal(t, first.Epoch, same.Epoch)
	require.Equal(t, first.OwnerID, same.OwnerID)
	d.mu.Lock()
	worker := d.workers["a"]
	d.mu.Unlock()
	require.NotNil(t, worker)
	require.False(t, executorDone(worker.executor), "rate refusal must not forfeit a valid owner")
}
