package jobs

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/duravela/djob/pkg/db"
	"github.com/duravela/djob/sdk/go/handlers"
)

type Worker struct {
	backend  Backend
	cfg      Config
	registry Registry
}

type actionAuthorityKey struct{}

// ActionAuthorityDeadline exposes the earliest applicable lease, lifecycle
// grant and operation submission deadline associated with this action.
// Remote adapters use it to bound/renew a worker's permission; it is not a claim
// token and cannot create or extend durable ownership.
func ActionAuthorityDeadline(ctx context.Context) (time.Time, bool) {
	read, ok := ctx.Value(actionAuthorityKey{}).(func() (time.Time, bool))
	if !ok || ctx.Err() != nil {
		return time.Time{}, false
	}
	return read()
}

func NewWorker(backend Backend, cfg Config, registry Registry) (*Worker, error) {
	if cfg.WorkerAdmission != nil {
		guard := *cfg.WorkerAdmission
		cfg.WorkerAdmission = &guard
	}
	if backend == nil {
		return nil, fmt.Errorf("job backend is required")
	}
	if err := cfg.defaults(); err != nil {
		return nil, err
	}
	copy := Registry{Handlers: make(map[Version]Handler), Drivers: make(map[Version]DriverFactory)}
	for key, handler := range registry.Handlers {
		if key.Name == "" || key.Version == "" || handler == nil {
			return nil, fmt.Errorf("invalid versioned handler registration")
		}
		copy.Handlers[key] = handler
	}
	for key, factory := range registry.Drivers {
		if key.Name == "" || key.Version == "" || factory == nil {
			return nil, fmt.Errorf("invalid versioned driver registration")
		}
		copy.Drivers[key] = factory
	}
	return &Worker{backend: backend, cfg: cfg, registry: copy}, nil
}

// Supports is capability discovery only. A matching registration cannot grant
// execution authority; Execute still commits a fresh claim and action permission.
func (w *Worker) Supports(run db.JobRun) bool {
	if run.Definition.WorkerRelease != "" && (w.cfg.WorkerAdmission == nil || w.cfg.WorkerAdmission.DeploymentID != run.Definition.WorkerRelease) {
		return false
	}
	if run.Runtime != db.StepRuntime || w.registry.Handlers[Version{Name: run.Definition.Handler, Version: run.Definition.HandlerVersion}] == nil {
		return false
	}
	return run.Binding == nil || w.registry.Drivers[Version{Name: run.Binding.Driver, Version: run.Binding.DriverVersion}] != nil
}

func newID() (string, error) {
	var data [16]byte
	if _, err := rand.Read(data[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(data[:]), nil
}

func errorText(value string) string {
	value = strings.ToValidUTF8(value, "\uFFFD")
	if len(value) > 4096 {
		value = value[:4096]
		for !utf8.ValidString(value) {
			value = value[:len(value)-1]
		}
	}
	return value
}

func receipt(command db.StateCommand, result db.StateResult) error {
	fingerprint, err := command.Fingerprint()
	if err != nil {
		return err
	}
	if result.RequestID != command.RequestID || result.Fingerprint != fingerprint {
		return fmt.Errorf("job receipt does not match proposed command")
	}
	return result.Err()
}

// Retrying an unacknowledged proposal retains the exact envelope, timestamp,
// and identities. A persisted duplicate receipt alone is never new I/O authority.
func propose(ctx context.Context, backend Backend, timeout time.Duration, command db.StateCommand) (db.StateResult, error) {
	var result db.StateResult
	var err error
	for range 2 {
		commit, cancel := context.WithTimeout(ctx, timeout)
		result, err = backend.ProposeStateCommand(commit, command)
		cancel()
		var rejection *db.CommandRejection
		if err == nil {
			return result, receipt(command, result)
		}
		if errors.As(err, &rejection) || ctx.Err() != nil {
			break
		}
	}
	return result, err
}

type execution struct {
	w             *Worker
	owner         db.JobOwner
	life          context.Context
	stopLife      context.CancelFunc
	work          context.Context
	stopWork      context.CancelFunc
	proposal      sync.Mutex
	lastAt        time.Time // Guarded by proposal; never used as local execution authority.
	mu            sync.Mutex
	deadline      time.Time // Contains a local monotonic clock; never persisted.
	leaseUntil    time.Time // Last confirmed durable lease, guarded by mu.
	lost          atomic.Bool
	durableCancel atomic.Bool
	budgetStop    atomic.Bool
	wg            sync.WaitGroup
}

func (e *execution) lose() { e.lost.Store(true); e.stopWork() }
func (e *execution) safe() bool {
	e.mu.Lock()
	deadline := e.deadline
	e.mu.Unlock()
	if e.lost.Load() || deadline.IsZero() || !time.Now().Before(deadline) {
		e.lose()
		return false
	}
	return true
}

func (e *execution) commit(build func(time.Time) db.JobCommand, renew bool) (db.StateResult, error) {
	e.proposal.Lock()
	defer e.proposal.Unlock()
	e.mu.Lock()
	hadLease := !e.deadline.IsZero()
	e.mu.Unlock()
	if e.lost.Load() || (hadLease && !e.safe()) {
		return db.StateResult{}, ErrOwnershipLost
	}
	started := time.Now()
	id, err := newID()
	if err != nil {
		return db.StateResult{}, err
	}
	at := started.UTC()
	if at.Before(e.lastAt) {
		at = e.lastAt
	}
	job := build(at)
	command := db.StateCommand{RequestID: "job/" + id, At: at, Job: &job}
	if job.Claim != nil && e.w.cfg.WorkerAdmission != nil {
		guard := *e.w.cfg.WorkerAdmission
		command.WorkerAdmission = &guard
	}
	result, err := propose(e.life, e.w.backend, e.w.cfg.CommitTimeout, command)
	if err != nil {
		return result, err
	}
	if result.Job == nil || result.Job.Run == nil || result.Job.Run.TenantID != e.owner.TenantID || result.Job.Run.ID != e.owner.RunID {
		e.lose()
		return result, ErrOwnershipLost
	}
	if result.Job.Run.LastTransition.After(e.lastAt) {
		e.lastAt = result.Job.Run.LastTransition
	}
	if hadLease && !e.safe() {
		return result, ErrOwnershipLost
	}
	if renew {
		deadline := started.Add(e.w.cfg.LeaseDuration - e.w.cfg.SafetyMargin)
		e.mu.Lock()
		// A clamped wall timestamp must not refresh local authority when the
		// durable lease did not advance. Bound every extension by the actual
		// confirmed durable extension as well as the local monotonic budget.
		if hadLease {
			bound := e.deadline.Add(result.Job.Run.LeaseUntil.Sub(e.leaseUntil))
			if bound.Before(deadline) {
				deadline = bound
			}
		}
		if !time.Now().Before(deadline) || e.lost.Load() {
			e.mu.Unlock()
			e.lose()
			return result, ErrOwnershipLost
		}
		e.deadline, e.leaseUntil = deadline, result.Job.Run.LeaseUntil
		e.mu.Unlock()
	}
	if !e.safe() {
		return result, ErrOwnershipLost
	}
	return result, nil
}

func (e *execution) start() {
	e.wg.Add(3)
	go func() {
		defer e.wg.Done()
		ticker := time.NewTicker(e.w.cfg.RenewInterval)
		defer ticker.Stop()
		for {
			select {
			case <-e.life.Done():
				return
			case <-ticker.C:
			}
			if e.lost.Load() {
				return
			}
			_, err := e.commit(func(at time.Time) db.JobCommand {
				return db.JobCommand{Renew: &db.RenewJob{JobOwner: e.owner, LeaseUntil: at.Add(e.w.cfg.LeaseDuration)}}
			}, true)
			if err != nil {
				var rejection *db.CommandRejection
				if errors.As(err, &rejection) && (rejection.Code == "lifecycle_expired" || rejection.Code == "lifecycle_limit") {
					// Renewal was explicitly denied, not lost. The original lease
					// still permits settlement and verified cleanup.
					e.budgetStop.Store(true)
					e.stopWork()
					return
				}
				e.lose()
				return
			}
		}
	}()
	go func() {
		defer e.wg.Done()
		// The watchdog is independent of blocked proposals and driver code.
		interval := max(time.Nanosecond, min(e.w.cfg.PollInterval, e.w.cfg.SafetyMargin/4))
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-e.life.Done():
				return
			case <-ticker.C:
			}
			if !e.safe() {
				return
			}
		}
	}()
	go func() {
		defer e.wg.Done()
		ticker := time.NewTicker(e.w.cfg.PollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-e.life.Done():
				return
			case <-ticker.C:
			}
			view, err := e.w.backend.GetJobView(e.owner.TenantID, e.owner.RunID)
			if err != nil {
				continue
			} // A read failure cannot extend authorization.
			if view.Run.CancelRequested {
				e.durableCancel.Store(true)
				e.stopWork()
			}
		}
	}()
}

func (e *execution) stop() { e.stopLife(); e.stopWork(); e.wg.Wait() }

// Execute claims one ready run. A resource-free wait returns to its dispatcher;
// a conversation holding resources stays here and renews through its waits.
// Callers may run different execution policies, but all claims use the same FSM.
func (w *Worker) Execute(ctx context.Context, tenant, runID string) (result Result, err error) {
	started := time.Now()
	claimConfirmed := false
	var cleanupFailure error
	if observe := w.cfg.OnExecution; observe != nil {
		observe(ExecutionObservation{Phase: ExecutionStarted})
		// Register first so driver cleanup and monitor joins finish before observation.
		defer func() {
			observe(ExecutionObservation{
				Phase: ExecutionReturned, Result: executionResult(result, err, claimConfirmed),
				Duration: time.Since(started), CleanupFailed: cleanupFailure != nil,
			})
		}()
	}
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	view, err := w.backend.GetJobView(tenant, runID)
	if err != nil {
		return Result{}, err
	}
	if view.Run.Runtime != db.StepRuntime {
		return Result{}, fmt.Errorf("unsupported runtime %q", view.Run.Runtime)
	}
	handler := w.registry.Handlers[Version{Name: view.Run.Definition.Handler, Version: view.Run.Definition.HandlerVersion}]
	if handler == nil {
		return Result{}, fmt.Errorf("versioned job handler is not registered")
	}
	if view.Run.Binding != nil && w.registry.Drivers[Version{Name: view.Run.Binding.Driver, Version: view.Run.Binding.DriverVersion}] == nil {
		return Result{}, fmt.Errorf("versioned job driver is not registered")
	}
	incarnation, err := newID()
	if err != nil {
		return Result{}, err
	}
	attemptID, err := newID()
	if err != nil {
		return Result{}, err
	}
	life, stopLife := context.WithCancel(context.Background())
	work, stopWork := context.WithCancel(ctx)
	e := &execution{w: w, lastAt: view.Run.LastTransition, owner: db.JobOwner{TenantID: tenant, RunID: runID, AttemptID: attemptID, OwnerID: w.cfg.OwnerPrefix + "/" + incarnation}, life: life, stopLife: stopLife, work: work, stopWork: stopWork}
	defer e.stop()
	claimed, err := e.commit(func(at time.Time) db.JobCommand {
		return db.JobCommand{Claim: &db.ClaimJob{JobOwner: e.owner, LeaseUntil: at.Add(w.cfg.LeaseDuration)}}
	}, true)
	if err != nil {
		return Result{}, err
	}
	if claimed.Job == nil || claimed.Job.Run == nil || claimed.Job.Run.OwnerID != e.owner.OwnerID || claimed.Job.Run.AttemptID != e.owner.AttemptID {
		return Result{}, ErrOwnershipLost
	}
	claimConfirmed = true
	w.observeAdmission(claimed.Job.Run)
	e.start()
	var driver Driver
	var sessionLost bool
	defer func() {
		if driver != nil {
			cleanupFailure = errors.Join(cleanupFailure, w.cleanup(driver))
		}
	}()
	finish := func(run *db.JobRun, d Decision, event *db.JobEvent) (Result, error) {
		quiet := cleanupFailure == nil
		if driver != nil {
			cleanupErr := w.cleanup(driver)
			driver = nil
			cleanupFailure = errors.Join(cleanupFailure, cleanupErr)
		}
		if cleanupFailure != nil {
			quiet = false
			d.Status = db.JobUnknown
			if d.Error == "" {
				d.Error = cleanupFailure.Error()
			} else {
				d.Error = errors.Join(errors.New(d.Error), cleanupFailure).Error()
			}
		}
		if !e.safe() {
			return Result{Run: run}, ErrOwnershipLost
		}
		// A concurrent cancellation may require retaining cancellation
		// intent first, then recording uncertainty for an unsettled slot.
		attempts := 2
		if run.Reservation != nil {
			attempts++
		}
		for range attempts {
			result, err := e.advance(run, event, d, quiet, time.Time{})
			if err == nil {
				return Result{Run: result.Job.Run}, nil
			}
			var rejection *db.CommandRejection
			if run.Reservation != nil && errors.As(err, &rejection) && rejection.Code == "effect_uncertain" && d.Status != db.JobUnknown {
				// A mismatched terminal response cannot release the reserved
				// provider slot. Retain the checkpoint for reconciliation.
				d = Decision{Kind: db.JobComplete, Status: db.JobUnknown, State: run.State, Error: rejection.Message}
				event = nil
				continue
			}
			if !errors.As(err, &rejection) || rejection.Code != "cancel_requested" {
				return Result{Run: run}, err
			}
			// Cancellation may commit during driver cleanup. Retain its intent
			// and known effect history while completing the same owned attempt.
			latest, readErr := w.backend.GetJobView(tenant, runID)
			if readErr != nil {
				return Result{Run: run}, readErr
			}
			run, event = latest.Run, nil
			d.State, d.Status = run.State, db.JobCancelled
		}
		return Result{Run: run}, fmt.Errorf("cancellation prevented durable completion")
	}
	// Previously unknown configuration keys cannot opt old definitions
	// into a different execution contract during a controller upgrade.
	if run := claimed.Job.Run; !run.Definition.ReservationProfile && handlers.HasReservationOption(run.Definition) {
		status := db.JobFailed
		if run.ActionCount != 0 {
			status = db.JobUnknown
		}
		return finish(run, Decision{Kind: db.JobComplete, Status: status, State: run.State, Error: "reservation mode requires a new definition revision"}, nil)
	}
	decisions := 0
	var deferred deferredPoll
	for {
		if !e.safe() {
			return Result{}, ErrOwnershipLost
		}
		view, err = w.backend.GetJobView(tenant, runID)
		if err != nil {
			return Result{}, err
		}
		run := view.Run
		e.proposal.Lock()
		if run.LastTransition.After(e.lastAt) {
			e.lastAt = run.LastTransition
		}
		e.proposal.Unlock()
		if run.OwnerID != e.owner.OwnerID || run.AttemptID != e.owner.AttemptID {
			e.lose()
			return Result{Run: run}, ErrOwnershipLost
		}
		// Stop immediately even on a lagging read. The committed action also
		// carries the stop across worker failure and lease expiry.
		if sessionLost || (run.PendingAction != nil && run.PendingAction.SessionLost) {
			return finish(run, Decision{Kind: db.JobComplete, State: run.State, Status: db.JobUnknown, Error: "driver session could not continue"}, nil)
		}
		if run.Lifecycle != nil && run.Lifecycle.Stopped {
			return finish(run, lifecycleCompletion(run, run.Lifecycle.Reason), nil)
		}
		if run.CancelRequested || e.durableCancel.Load() {
			status := db.JobCancelled
			if run.PendingAction != nil && run.PendingAction.Status == db.EffectUnknown {
				status = db.JobUnknown
			}
			return finish(run, Decision{Kind: db.JobComplete, State: run.State, Status: status, Error: run.CancelReason}, nil)
		}
		if lifecycleDue(run) {
			if err := e.expireLifecycle(run); err != nil {
				return Result{Run: run}, err
			}
			continue
		}
		if e.budgetStop.Load() {
			return finish(run, lifecycleCompletion(run, "job lifecycle budget exhausted"), nil)
		}
		if e.work.Err() != nil {
			quietErr := w.cleanup(driver)
			driver = nil
			cleanupFailure = errors.Join(cleanupFailure, quietErr)
			if !e.safe() {
				return Result{Run: run}, ErrOwnershipLost
			}
			if quietErr == nil && len(run.Resources) == 0 && (run.PendingAction == nil || (run.PendingAction.Status != db.EffectAuthorized && run.PendingAction.Status != db.EffectUnknown)) {
				result, err := e.commit(func(time.Time) db.JobCommand { return db.JobCommand{Yield: &db.YieldJob{JobOwner: e.owner}} }, false)
				if err != nil {
					return Result{Run: run}, err
				}
				return Result{Run: result.Job.Run, Yielded: true}, ctx.Err()
			}
			return finish(run, Decision{Kind: db.JobComplete, State: run.State, Status: db.JobUnknown, Error: "worker interrupted"}, nil)
		}
		if run.PendingAction != nil && run.PendingAction.Status == db.EffectUnknown {
			return finish(run, Decision{Kind: db.JobComplete, State: run.State, Status: db.JobUnknown, Error: run.PendingAction.Error}, nil)
		}
		if run.Control != nil && run.Control.PauseRequested && run.Status != db.JobPaused {
			// Held resources may protect a live, non-reconstructible session.
			// Keep renewing that attempt. Free attempts can return to the pool.
			free := len(run.Resources) == 0
			if free && driver != nil {
				cleanupFailure = w.cleanup(driver)
				driver = nil
				if cleanupFailure != nil {
					return finish(run, Decision{Kind: db.JobComplete, State: run.State, Status: db.JobUnknown}, nil)
				}
			}
			parked, err := e.commit(func(time.Time) db.JobCommand {
				return db.JobCommand{Park: &db.ParkJob{JobOwner: e.owner, ExpectedStep: run.Step, Quiescent: free}}
			}, false)
			if err != nil {
				var rejection *db.CommandRejection
				if errors.As(err, &rejection) {
					switch rejection.Code {
					case "cancel_requested", "lifecycle_expired":
						continue
					case "lifecycle_limit":
						return finish(run, lifecycleCompletion(run, rejection.Error()), nil)
					}
				}
				return Result{Run: run}, err
			}
			if free {
				return Result{Run: parked.Job.Run, Yielded: true}, nil
			}
			continue
		}
		// A controller's clock can mark a resumed timer ready before the
		// worker's clock reaches WakeAt. Only a matching event can wake it early.
		waiting := run.Status == db.JobWaiting || !run.WakeAt.IsZero()
		if run.Status == db.JobPaused || waiting && view.Event == nil && (run.WakeAt.IsZero() || time.Now().Before(run.WakeAt)) {
			e.waitForChange(run, time.Time{})
			continue
		}
		var eventID string
		if view.Event != nil {
			eventID = view.Event.ID
		}
		if deferred.pending(run, eventID) {
			if until := deferred.waitUntil(w.backend, run); !until.IsZero() {
				e.waitForChange(run, until)
				continue
			}
			deferred = deferredPoll{}
		}
		if decisions >= w.cfg.MaxDecisions {
			return finish(run, decisionLimit(run), view.Event)
		}
		// Every handler invocation spends one decision, even if a poll is
		// deferred locally or rejected by the controller's clock.
		decisions++
		input := View{Run: executionRun(*run), Event: view.Event, Now: time.Now().UTC()}
		decision, nextErr := handler(input)
		if errors.Is(nextErr, ErrHandlerUnavailable) {
			// Reuse the interruption path: pure work can yield; any held
			// physical authority retains conservative unknown semantics.
			e.stopWork()
			continue
		}
		if nextErr != nil {
			return finish(run, Decision{Kind: db.JobComplete, State: run.State, Status: db.JobFailed, Error: nextErr.Error()}, view.Event)
		}
		if decision.Kind == db.JobComplete {
			return finish(run, decision, view.Event)
		}
		if pollDeferred(run, decision) {
			deferred = deferredPoll{step: run.Step, eventID: eventID, until: run.Lifecycle.NextPollAt}
			continue
		}
		release := decision.Kind == db.JobWaitRelease || decision.Kind == db.JobWaitReserve
		if (release || decision.Kind == db.JobWait && len(run.Resources) == 0) && driver != nil {
			cleanupErr := w.cleanup(driver)
			driver = nil
			cleanupFailure = errors.Join(cleanupFailure, cleanupErr)
			if cleanupErr != nil {
				return finish(run, Decision{Kind: db.JobComplete, State: run.State, Status: db.JobUnknown, Error: cleanupErr.Error()}, view.Event)
			}
		}
		result, err := e.advance(run, view.Event, decision, release, input.Now)
		if err != nil {
			var rejection *db.CommandRejection
			if errors.As(err, &rejection) {
				switch rejection.Code {
				case "cancel_requested", "pause_requested", "lifecycle_expired":
					continue
				case "lifecycle_limit":
					return finish(run, lifecycleCompletion(run, rejection.Error()), nil)
				case "poll_too_soon":
					e.waitForChange(run, time.Time{})
					continue
				case "resource_rate_action":
					// The attempted checkpoint and inbox consumption rolled
					// back. Keep the same attempt, driver and lease. The next
					// evaluation rechecks cancellation, pause and deadlines.
					deferred = deferAction(run, eventID, decision.Operation, rejection.RetryAt)
					continue
				case "effect_uncertain", "invalid", "not_quiescent", "not_ready":
					if run.Reservation != nil {
						return finish(run, Decision{Kind: db.JobComplete, State: run.State, Status: db.JobUnknown, Error: rejection.Message}, nil)
					}
				}
			}
			return Result{Run: run}, err
		}
		run = result.Job.Run
		if (decision.Kind == db.JobWait || release) && run.OwnerID == "" {
			return Result{Run: run, Yielded: true}, nil
		}
		if decision.Kind != db.JobDoAction {
			continue
		}
		if !e.safe() {
			return Result{Run: run}, ErrOwnershipLost
		}
		action := result.Job.Action
		if action == nil || action.TenantID != tenant || action.RunID != runID || action.AttemptID != e.owner.AttemptID || action.Status != db.EffectAuthorized || action.Sequence != run.ActionCount {
			e.lose()
			return Result{Run: run}, ErrOwnershipLost
		}
		effect := Effect{Status: db.EffectFailed}
		var driverDuration time.Duration
		var driverInvoked bool
		submitBy, submitErr := submissionDeadline(run, action.Operation)
		if lifecycleDue(run) {
			effect.Error = "job lifecycle expired before driver dispatch"
		} else if e.work.Err() != nil {
			effect.Error = e.work.Err().Error()
		} else if submitErr != nil {
			effect.Error = submitErr.Error()
		} else if !submitBy.IsZero() && !time.Now().Before(submitBy) {
			effect.Error = "operation deadline elapsed before submission"
		} else {
			if driver == nil {
				factory := w.registry.Drivers[Version{Name: run.Binding.Driver, Version: run.Binding.DriverVersion}]
				driver, err = factory(executionRun(*run))
				if err == nil && driver == nil {
					err = fmt.Errorf("driver factory returned nil")
				}
			}
			if err != nil {
				effect.Error = err.Error()
			} else if !e.safe() {
				return Result{Run: run}, ErrOwnershipLost
			} else if lifecycleDue(run) {
				effect.Error = "job lifecycle expired before driver dispatch"
			} else {
				operation, cancel := e.actionContext(run, submitBy)
				key := sha256.Sum256([]byte(fmt.Sprintf("%d:%s/%d:%s/%d", len(tenant), tenant, len(runID), runID, action.Sequence)))
				// Driver preparation can outlast the original decision. Check
				// the clock too, even if the cancellation timer has not run.
				if !submitBy.IsZero() && !time.Now().Before(submitBy) {
					effect.Error = "operation deadline elapsed before submission"
				} else if err := operation.Err(); err != nil {
					effect.Error = err.Error()
				} else {
					started := time.Now()
					effect = driver.Execute(operation, Action{TenantID: tenant, RunID: runID, AttemptID: e.owner.AttemptID, Sequence: action.Sequence, Operation: action.Operation, Input: action.Input, IdempotencyKey: hex.EncodeToString(key[:])})
					driverDuration, driverInvoked = time.Since(started), true
				}
				cancel()
			}
		}
		if effect.Status != db.EffectSucceeded && effect.Status != db.EffectFailed && effect.Status != db.EffectUnknown {
			effect.Status, effect.Error = db.EffectUnknown, "driver returned an invalid effect outcome"
		}
		sessionLost = effect.SessionLost
		if len(effect.Data) > 1<<20 {
			effect.Data = nil
			effect.Error += "; driver result exceeds 1 MiB"
			sessionLost = true
		}
		recordStarted := time.Now()
		_, recordErr := e.commit(func(time.Time) db.JobCommand {
			return db.JobCommand{CompleteAction: &db.CompleteJobAction{JobOwner: e.owner, Sequence: action.Sequence, Status: effect.Status, Result: effect.Data, Error: errorText(effect.Error), SessionLost: sessionLost}}
		}, false)
		if observe := w.cfg.OnAction; observe != nil {
			observe(ActionObservation{
				Status: effect.Status, DriverInvoked: driverInvoked, DriverDuration: driverDuration,
				RecordDuration: time.Since(recordStarted), RecordConfirmed: recordErr == nil,
			})
		}
		if recordErr != nil {
			return Result{Run: run}, recordErr
		}
	}
}

func (e *execution) advance(run *db.JobRun, event *db.JobEvent, d Decision, quiet bool, viewTime time.Time) (db.StateResult, error) {
	if d.WaitFor < 0 || (d.WaitFor != 0 && ((d.Kind != db.JobWait && d.Kind != db.JobWaitRelease && d.Kind != db.JobWaitReserve) || !d.WakeAt.IsZero())) {
		return db.StateResult{}, fmt.Errorf("relative wait duration must be positive and exclude an absolute deadline")
	}
	result, err := e.commit(func(at time.Time) db.JobCommand {
		c := &db.AdvanceJob{JobOwner: e.owner, ExpectedStep: run.Step, Kind: d.Kind, State: d.State, Operation: d.Operation, Input: d.Input, WaitKey: d.WaitKey, WakeAt: d.WakeAt, Status: d.Status, Result: d.Result, Error: errorText(d.Error), Quiescent: quiet}
		if d.Kind == db.JobWaitRelease {
			c.Kind, c.ReleaseOnWait = db.JobWait, true
		} else if d.Kind == db.JobWaitReserve {
			c.Kind, c.ReserveOnWait = db.JobWait, true
		}
		if d.WaitFor != 0 {
			c.WakeAt = at.Add(d.WaitFor)
		} else if c.Kind == db.JobWait && d.WakeAt.After(viewTime) && !d.WakeAt.After(at) {
			// A timer valid at the handler's decision can elapse during cleanup.
			// Commit the release with the earliest future time the FSM accepts.
			c.WakeAt = at.Add(time.Nanosecond)
		}
		if event != nil {
			c.EventID = event.ID
		}
		return db.JobCommand{Advance: c}
	}, false)
	if err == nil {
		e.observeEventConsumed(run, event, result, time.Now())
	}
	return result, err
}

// Keep controller context and dependency bookkeeping out of driver and
// handler inputs. The notification itself travels in the normal event slot.
func executionRun(run db.JobRun) db.JobRun {
	run.Reservation = nil
	run.Definition.ReservationProfile = false
	run.Lifecycle = nil
	run.Control, run.Dependency, run.Dependents, run.ParentID = nil, nil, nil, ""
	return run
}

func (w *Worker) cleanup(driver Driver) error {
	if driver == nil {
		return nil
	}
	recovery, cancel := context.WithTimeout(context.Background(), w.cfg.RecoveryTimeout)
	recoverErr := driver.Quiesce(recovery)
	cancel()
	closing, cancel := context.WithTimeout(context.Background(), w.cfg.RecoveryTimeout)
	closeErr := driver.Close(closing)
	cancel()
	return errors.Join(recoverErr, closeErr)
}
