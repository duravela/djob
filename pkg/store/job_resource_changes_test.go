package store

import (
	"testing"
	"time"

	"github.com/duravela/djob/pkg/commit"
	"github.com/duravela/djob/pkg/db"
	"github.com/stretchr/testify/require"
)

func TestCommittedReleaseWakesDispatchers(t *testing.T) {
	s, proposals, commits := newTestJobQueue(t)
	at := time.Now().UTC()
	apply := func(i uint64, c db.StateCommand) {
		c.At = at
		reply := proposeStateAsync(s, t.Context(), c)
		data := receiveProposal(t, proposals)
		applyCommit(t, commits, &commit.Commit{Entries: []commit.Entry{{Index: i, Data: data}}})
		require.NoError(t, receiveStateReply(t, reply).err)
	}
	apply(1, db.StateCommand{RequestID: "config", Configure: &db.ConfigureChannel{ID: "gateway", GatewayID: "gateway", Protocol: "fake", Endpoint: "test:502"}})
	a, b := s.JobResourceChanges(), s.JobResourceChanges()
	apply(2, db.StateCommand{RequestID: "take", Acquire: &db.AcquireChannel{ChannelID: "gateway", OwnerID: "operator", LeaseUntil: at.Add(time.Minute)}})
	select {
	case <-a:
		t.Fatal("claim signaled release")
	default:
	}
	apply(3, db.StateCommand{RequestID: "free", Release: &db.ReleaseChannel{ChannelOwner: db.ChannelOwner{ChannelID: "gateway", OwnerID: "operator", Epoch: 1}, Quiescent: true}})
	for _, c := range []<-chan struct{}{a, b} {
		select {
		case <-c:
		case <-time.After(time.Second):
			t.Fatal("release signal missing")
		}
	}
	select {
	case <-s.JobResourceChanges():
		t.Fatal("subsequent scan got stale wake")
	default:
	}

	apply(4, db.StateCommand{RequestID: "tenant", Job: &db.JobCommand{PutTenant: &db.PutJobTenant{Tenant: db.JobTenant{ID: "t"}}}})
	apply(5, db.StateCommand{RequestID: "device", Job: &db.JobCommand{PutResource: &db.PutJobResource{Spec: db.ResourceSpec{ID: "device", Duplex: "half", Capacity: 1}}}})
	change := func(i, rev uint64, request string, allow bool) {
		t.Helper()
		apply(i, db.StateCommand{RequestID: request, Job: &db.JobCommand{Grant: &db.PutResourceGrant{
			ExpectedRevision: rev, Grant: db.ResourceGrant{TenantID: "t", ResourceID: "device", Allowed: allow},
		}}})
	}
	change(6, 0, "grant", true)
	signal := s.JobResourceChanges()
	change(7, 1, "revoke", false)
	select {
	case <-signal:
		t.Fatal("revocation signaled availability")
	default:
	}
	change(8, 2, "restore", true)
	select {
	case <-signal:
	case <-time.After(time.Second):
		t.Fatal("restored grant failed to wake dispatcher")
	}
}

func TestResourcePoolWakeAfterPartialRecoveryOrReopen(t *testing.T) {
	r := &db.JobResource{Spec: db.ResourceSpec{ID: "pool", Capacity: 2, Duplex: "none"}, State: db.ResourceOwned, Epoch: 2, Maintenance: &db.ResourceMaintenance{Actor: "operator"}}
	hint := func() bool { return releasedJobResource([]db.StateResult{{Job: &db.JobResult{Resource: r.Receipt()}}}) }
	require.False(t, hint(), "hold must not announce availability")
	r.Maintenance = nil
	require.True(t, hint(), "reopen with another owner")
	r.State = db.ResourceBlocked
	require.True(t, hint(), "one block remains after a partial resolution")
	r.Spec.Capacity = 1
	require.False(t, hint(), "a blocked exclusive resource cannot admit another owner")
}
