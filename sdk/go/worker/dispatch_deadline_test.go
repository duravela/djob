// Copyright (c) 2026 Sebastian Kaiser
// SPDX-License-Identifier: Apache-2.0

package worker

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/duravela/djob/sdk/go"
	wire "github.com/duravela/djob/sdk/go/worker/protocol/v1"
)

// Simulate a deadline reached immediately before the cancellation callback
// runs. The shared v1/v2 dispatch path must also consult the clock.
type pendingDeadline struct {
	context.Context
	at time.Time
}

func (d pendingDeadline) Deadline() (time.Time, bool) { return d.at, true }

type deadlineDriver struct{ calls, closed int }

func (d *deadlineDriver) Execute(context.Context, djob.Action) djob.Effect {
	d.calls++
	return djob.Effect{Status: djob.EffectSucceeded}
}
func (*deadlineDriver) Quiesce(context.Context) error { return nil }
func (d *deadlineDriver) Close(context.Context) error { d.closed++; return nil }

func TestIndependentWorkerRechecksDeadlineAfterFactory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		driver := new(deadlineDriver)
		c := &client{cfg: Config{TenantID: "t", Registry: djob.Registry{Drivers: map[djob.Version]djob.DriverFactory{
			{Name: "test", Version: "1"}: func(djob.JobRun) (djob.Driver, error) {
				time.Sleep(time.Second)
				return driver, nil
			},
		}}}}
		run := &djob.JobRun{TenantID: "t", ID: "run", OwnerID: "owner", AttemptID: "a", Binding: &djob.JobBinding{Driver: "test", DriverVersion: "1"},
			PendingAction: &djob.JobAction{TenantID: "t", RunID: "run", AttemptID: "a", Sequence: 1, Operation: "submit", Status: djob.EffectAuthorized}}
		cmd := wire.Command{Kind: wire.Execute, Run: run, Action: &djob.Action{TenantID: "t", RunID: "run", AttemptID: "a", Sequence: 1, Operation: "submit", IdempotencyKey: "key"}}
		ctx := pendingDeadline{Context: t.Context(), at: time.Now().Add(time.Second)}
		result, err := c.execute(ctx, cmd)
		if err != nil || result.Effect == nil || result.Effect.Status != djob.EffectFailed || result.Effect.SessionLost || driver.calls != 0 {
			t.Fatalf("elapsed deadline started %d calls, effect=%+v err=%v", driver.calls, result.Effect, err)
		}
		if _, err := c.execute(t.Context(), wire.Command{Kind: wire.Close, Run: run}); err != nil || driver.closed != 1 {
			t.Fatalf("cleanup after skipped dispatch: %d closes, err=%v", driver.closed, err)
		}
	})
}
