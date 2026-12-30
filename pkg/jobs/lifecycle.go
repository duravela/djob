package jobs

import (
	"context"
	"errors"
	"time"

	"github.com/duravela/djob/pkg/db"
	"github.com/duravela/djob/sdk/go/handlers"
)

// Permission to issue work and permission to record its result have different
// deadlines. A stopped attempt keeps its last verified lease for cleanup.
func lifecycleDue(run *db.JobRun) bool {
	return run.Lifecycle != nil && (run.Lifecycle.Stopped || run.Lifecycle.Elapsed || !time.Now().Before(run.Lifecycle.Deadline))
}

func lifecycleCompletion(run *db.JobRun, reason string) Decision {
	status := db.JobCancelled
	if run.ActionCount > 0 {
		// In particular, a successful submit can leave remote work in progress
		// after PendingAction is cleared by a wait.
		status = db.JobUnknown
	}
	return Decision{Kind: db.JobComplete, State: run.State, Status: status, Error: reason}
}

// A stale deadline read is not permission to stop a renewed grant. Race the
// leader's sweeper through the same revision-checked transition.
func (e *execution) expireLifecycle(run *db.JobRun) error {
	_, err := e.commit(func(time.Time) db.JobCommand {
		return db.JobCommand{ExpireLifecycle: &db.ExpireJobLifecycle{
			TenantID: run.TenantID, RunID: run.ID, Deadline: run.Lifecycle.Deadline, ExpectedRevision: run.Lifecycle.Revision,
		}}
	}, false)
	var rejection *db.CommandRejection
	if errors.As(err, &rejection) {
		switch rejection.Code {
		case "not_due", "revision_conflict", "not_ready", "stale_time":
			// Even a cancelled attempt may still be recording its last result.
			// Avoid spinning on stale reads when its work context is already done.
			select {
			case <-e.life.Done():
			case <-time.After(e.w.cfg.PollInterval):
			}
			return nil
		}
	}
	return err
}

func (e *execution) waitForChange(run *db.JobRun, pollAt time.Time) {
	delay := e.w.cfg.PollInterval
	if run.Lifecycle != nil {
		if until := time.Until(run.Lifecycle.Deadline); until > 0 {
			delay = min(delay, until)
		}
	}
	if !pollAt.IsZero() {
		delay = min(delay, time.Until(pollAt))
	}
	select {
	case <-e.work.Done():
	case <-time.After(delay):
	}
}

// A queued callback may wake an operation before the next permitted lookup.
// Leave the event and checkpoint untouched, and re-evaluate only on change or
// at the earliest permitted time. Cancellation and pause still take priority.
type deferredPoll struct {
	step    uint64
	eventID string
	until   time.Time
	probeAt time.Time
}

// Let the handler observe the submission deadline before spending credit.
func deferAction(run *db.JobRun, eventID, operation string, retryAt time.Time) deferredPoll {
	now := time.Now()
	if !retryAt.After(now) {
		// A controller clock behind our own must not cause a hot loop.
		retryAt = now.Add(100 * time.Millisecond)
	}
	if deadline, err := submissionDeadline(run, operation); err == nil && !deadline.IsZero() && deadline.Before(retryAt) {
		retryAt = deadline
	}
	return deferredPoll{step: run.Step, eventID: eventID, until: retryAt, probeAt: now.Add(time.Second)}
}

// Check for a cleared policy at most once per second while throttled.
// A read is only a wake-up hint. No handler invocation, decision budget
// or Raft receipt is needed while any required lane remains unavailable.
func (p *deferredPoll) waitUntil(b Backend, run *db.JobRun) time.Time {
	if p.probeAt.IsZero() || !p.probeAt.Before(p.until) {
		return p.until
	}
	now := time.Now()
	if !now.Before(p.probeAt) {
		reader, ok := b.(interface {
			GetJobResource(string) (*db.JobResource, error)
		})
		if !ok {
			return p.until
		}
		ready := true
		for _, id := range run.Resources {
			resource, err := reader.GetJobResource(id)
			if err != nil || resource == nil || now.Before(resource.ActionNextAt) {
				ready = false
				break
			}
		}
		if ready {
			return time.Time{}
		}
		p.probeAt = now.Add(time.Second)
	}
	if p.probeAt.Before(p.until) {
		return p.probeAt
	}
	return p.until
}

func (p deferredPoll) pending(run *db.JobRun, eventID string) bool {
	return !p.until.IsZero() && p.step == run.Step && p.eventID == eventID && time.Now().Before(p.until)
}

func pollDeferred(run *db.JobRun, d Decision) bool {
	return run.Lifecycle != nil && run.Definition.Handler == "operation" && run.Definition.HandlerVersion == "1" &&
		d.Kind == db.JobDoAction && (d.Operation == "poll" || d.Operation == "reconcile") &&
		time.Now().Before(run.Lifecycle.NextPollAt)
}

// Only the first submission starts external work. Cancel, reconcile and poll
// retain the existing grant and lease limits. Derive the hard cutoff from
// the committed definition, never a remote handler's proposed checkpoint.
func submissionDeadline(run *db.JobRun, operation string) (time.Time, error) {
	if operation != "submit" || run.Definition.Handler != "operation" || run.Definition.HandlerVersion != "1" {
		return time.Time{}, nil
	}
	deadline, err := handlers.OperationDeadline(*run)
	if err != nil {
		return time.Time{}, err
	}
	now := time.Now()
	return now.Add(deadline.Sub(now)), nil
}

// Pin the action to the grant the FSM confirmed with its authorization. A
// later renewal of the attempt cannot extend an already dispatched operation
// past that grant or its submission deadline. Both embedded drivers and
// remote authority checks receive this ceiling. Cleanup and receipt recording
// continue under the lease.
func (e *execution) actionContext(run *db.JobRun, ceiling time.Time) (context.Context, context.CancelFunc) {
	now := time.Now()
	deadline := now.Add(e.w.cfg.OperationTimeout)
	if run.Lifecycle != nil {
		grant := now.Add(run.Lifecycle.Deadline.Sub(now))
		if ceiling.IsZero() || grant.Before(ceiling) {
			ceiling = grant
		}
	}
	if !ceiling.IsZero() && ceiling.Before(deadline) {
		deadline = ceiling
	}
	ctx, cancel := context.WithDeadline(e.work, deadline)
	ctx = context.WithValue(ctx, actionAuthorityKey{}, func() (time.Time, bool) {
		if !e.safe() {
			return time.Time{}, false
		}
		e.mu.Lock()
		defer e.mu.Unlock()
		if !ceiling.IsZero() && ceiling.Before(e.deadline) {
			return ceiling, time.Now().Before(ceiling)
		}
		return e.deadline, true
	})
	return ctx, cancel
}
