package server

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/duravela/djob/pkg/db"
	"github.com/duravela/djob/sdk/go"
	"github.com/stretchr/testify/require"
)

type delayedWorkerView struct {
	workerBackend
	run *db.JobRun
}

func (b delayedWorkerView) GetJobView(_, _ string) (db.JobView, error) {
	time.Sleep(time.Second)
	return db.JobView{Run: b.run}, nil
}

func TestRemoteWorkerExpiredActionBeforeQueueing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		run := db.JobRun{TenantID: "t", ID: "run", OwnerID: "owner", AttemptID: "a",
			PendingAction: &db.JobAction{Sequence: 1, Operation: "submit", Status: db.EffectAuthorized}}
		hub := &remoteWorkers{backend: delayedWorkerView{run: &run}}
		s := &workerSession{hub: hub, life: t.Context()}
		driver := &workerDriver{session: s, run: run}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		effect := driver.Execute(ctx, djob.Action{Operation: "submit", Sequence: 1})
		deadline, ok := ctx.Deadline()
		require.True(t, ok)
		require.True(t, time.Now().Equal(deadline))
		require.Zero(t, s.sequence)
		require.Nil(t, s.pending)
		require.Equal(t, djob.EffectFailed, effect.Status)
		require.False(t, effect.SessionLost)
	})
}
