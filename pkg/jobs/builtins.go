package jobs

import (
	"github.com/duravela/djob/pkg/db"
	"github.com/duravela/djob/sdk/go/handlers"
)

type RequestReplyInput = handlers.RequestReplyInput

// Builtins returns the supplied protocol-agnostic SDK handlers.
func Builtins() Registry { return handlers.Builtins() }

// Budget exhaustion stops the worker without calling the handler again.
// For operation/1 a successful exchange can leave the provider working,
// even after a wait has cleared PendingAction. Only a rejected submission
// rules that out. Keep the receipt for resolution and parents waiting.
func decisionLimit(run *db.JobRun) Decision {
	status := db.JobFailed
	if run.Definition.Handler == "operation" && run.Definition.HandlerVersion == "1" && run.ActionCount > 0 {
		a := run.PendingAction
		if !(run.ActionCount == 1 && a != nil && a.Operation == "submit" && a.Status == db.EffectFailed) {
			status = db.JobUnknown
		}
	}
	return Decision{Kind: db.JobComplete, State: run.State, Status: status, Error: "decision budget exhausted"}
}
