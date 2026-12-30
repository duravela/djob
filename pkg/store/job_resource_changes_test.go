package store

import (
	"github.com/duravela/djob/pkg/commit"
	"github.com/duravela/djob/pkg/db"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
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
}
