package store

import (
	"time"

	"github.com/duravela/djob/pkg/db"
	djob "github.com/duravela/djob/sdk/go"
)

// Replay the historical client-time resume decision with an observation
// before the wake deadline. New commands use a different time rule.
func init() {
	observe = func(c *db.StateCommand) {
		j := c.Job
		if j.Lifecycle != nil || j.Activate != nil || j.Cancel != nil || j.Launch != nil || j.Claim != nil || j.Advance != nil || j.CompleteAction != nil || j.Signal != nil ||
			j.Control != nil || (j.Purge != nil && db.CurrentCommandVersion >= 29) {
			c.JobObservedAt = at
		}
		if c.RequestID == "resume" {
			c.At = at.Add(time.Second)
		}
	}
	interactive = func(ok submit) []string {
		owner := db.JobOwner{TenantID: "t", RunID: "next", AttemptID: "two", OwnerID: "other-worker"}
		ok("release", db.JobCommand{Advance: &db.AdvanceJob{JobOwner: owner, Kind: db.JobWait, ReleaseOnWait: true, Quiescent: true, WakeAt: at.Add(time.Second)}})
		ok("pause", db.JobCommand{Control: &db.ControlJob{TenantID: "t", RunID: "next", Actor: "writer", Change: djob.JobControlChange{Pause: true}}})
		ok("resume", db.JobCommand{Control: &db.ControlJob{TenantID: "t", RunID: "next", Actor: "writer", Change: djob.JobControlChange{Resume: true, ExpectedRevision: 1}}})
		// Capture the original accounting for reverse edges and redelivery.
		policy := djob.DefaultJobLifecyclePolicy()
		policy.MaxHistoryBytes = 32 << 10
		ok("policy", db.JobCommand{Lifecycle: &db.LifecycleJob{TenantID: "t", Actor: "ops", Change: djob.JobLifecycleChange{Policy: &policy, Reason: "limit"}}})
		for _, id := range []string{"parent", "child"} {
			ok(id, db.JobCommand{Launch: &db.LaunchJob{TenantID: "t", RunID: id, DefinitionID: "job", DefinitionRevision: 1}})
		}
		ok("link", db.JobCommand{Control: &db.ControlJob{
			TenantID: "t", RunID: "parent", Actor: "writer", Change: djob.JobControlChange{Dependency: &djob.DependencyRequest{RunID: "child"}},
		}})
		ok("detach", db.JobCommand{Cancel: &db.CancelJob{TenantID: "t", RunID: "parent", Reason: "done"}})
		ok("trigger", db.JobCommand{PutTrigger: &db.PutJobTrigger{Definition: db.JobTriggerDefinition{
			TenantID: "t", ID: "ingest", DefinitionID: "job", DefinitionRevision: 1, MaxPending: 1, Event: &db.EventTriggerSpec{Source: "meters"},
		}}})
		activation := db.JobCommand{Activate: &db.ActivateJob{
			TenantID: "t", TriggerID: "ingest", Source: "meters", EventID: "e1", OccurredAt: at, Data: []byte("measurement"),
		}}
		id := ok("activate", activation).Job.Activation.RunID
		ok("redeliver", activation)
		return []string{"parent", "child", id}
	}
}
