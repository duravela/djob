package db

import (
	"bytes"
	"math"
	"slices"
	"time"

	djob "github.com/duravela/djob/sdk/go"
	"go.etcd.io/bbolt"
)

// Only the authenticated controller constructs Actor. A control revision
// fences a principal independently of the worker attempt and handler step.
type ControlJob struct {
	TenantID, RunID, Actor string
	Change                 djob.JobControlChange
}

// ParkJob is an internal worker acknowledgement. A live reservation stays
// with its original attempt. Only a resource-free attempt can park unowned.
type ParkJob struct {
	JobOwner
	ExpectedStep uint64
	Quiescent    bool
}

func cloneControl(c *djob.JobControlState) *djob.JobControlState {
	out := jobCopy(c)
	if out != nil {
		out.Handover = bytes.Clone(c.Handover)
		out.Callback = jobCopy(c.Callback)
		out.Phase = jobCopy(c.Phase)
		if out.Phase != nil {
			out.Phase.Resources = slices.Clone(c.Phase.Resources)
		}
	}
	return out
}

func pausePending(run *JobRun) bool { return run.Control != nil && run.Control.PauseRequested }
func managedJob(run *JobRun) bool   { return run.Control != nil && run.Control.Controller != "" }

// Match the credential subject vocabulary, including OIDC mappings.
func validController(id string) bool {
	if len(id) == 0 || len(id) > 128 {
		return false
	}
	for _, ch := range id {
		if ch < '!' || ch > '~' {
			return false
		}
	}
	return true
}

func controlOperationCount(v djob.JobControlChange) int {
	n := 0
	for _, selected := range []bool{v.Launch != nil, v.Pause, v.Resume, v.Phase != nil, v.Handover != nil, v.Dependency != nil, v.Signal != nil, v.Cancel != nil, v.OperatorCancel != nil, v.GrantCallback != nil, v.RevokeCallback} {
		if selected {
			n++
		}
	}
	return n
}

func controlJob(tx *bbolt.Tx, s *jobChanges, command StateCommand, c ControlJob, r *JobResult) error {
	at := command.At
	v := c.Change
	if controlOperationCount(v) != 1 || !validIdentity(c.TenantID) || !validIdentity(c.RunID) || !validController(c.Actor) {
		return reject("invalid", "expected a tenant, run, authenticated subject and one control operation")
	}
	if l := v.Launch; l != nil {
		if v.ExpectedRevision != 0 || !validIdentity(l.DefinitionID) || l.DefinitionRevision == 0 {
			return reject("invalid", "controlled launch requires a pinned definition and revision zero")
		}
		control := &djob.JobControlState{Revision: 1, Controller: c.Actor, PauseRequested: l.Paused, ChangedBy: c.Actor, ChangedAt: at}
		return launchWithControl(tx, s, at, LaunchJob{TenantID: c.TenantID, RunID: c.RunID, DefinitionID: l.DefinitionID, DefinitionRevision: l.DefinitionRevision}, control, r)
	}
	run, err := readRecord[JobRun](tx, jobRunsBucket, jobKey(c.TenantID, c.RunID))
	if err != nil {
		return err
	}
	before := *run
	control := cloneControl(run.Control)
	if control == nil {
		control = &djob.JobControlState{}
	}
	if control.Controller != "" && control.Controller != c.Actor && v.OperatorCancel == nil {
		return reject("resource_denied", "this subject does not control the run")
	}
	if control.Revision != v.ExpectedRevision {
		return reject("revision_conflict", "job control revision changed")
	}
	if op := v.OperatorCancel; op != nil {
		if err := validResolution(c.Actor, op.Reason); err != nil {
			return err
		}
		if !managedJob(run) || run.Status.Terminal() || run.CancelRequested {
			return reject("not_ready", "operator cancellation requires an active controlled run")
		}
		if err := requestJobCancellation(tx, s, command, CancelJob{TenantID: c.TenantID, RunID: c.RunID, Reason: op.Reason}, r, true); err != nil {
			return err
		}
		s.put(jobResolutionsBucket, command.RequestID, &JobResolution{RequestID: command.RequestID, TenantID: c.TenantID, RunID: c.RunID, Actor: c.Actor, Reason: op.Reason, Status: r.Run.Status, At: at})
		return nil
	}
	if m := v.Signal; m != nil {
		return deliverJobEvent(tx, s, at, SignalJob{TenantID: c.TenantID, RunID: c.RunID, EventID: m.EventID, Key: m.Key, Data: m.Data}, r, run)
	}
	if v.Cancel != nil {
		return requestJobCancellation(tx, s, command, CancelJob{TenantID: c.TenantID, RunID: c.RunID, Reason: v.Cancel.Reason}, r, true)
	}
	if run.Status.Terminal() || run.CancelRequested {
		return reject("not_ready", "cannot change a finished or cancelling run")
	}
	if control.Revision == math.MaxUint64 {
		return reject("exhausted", "job control revision exhausted")
	}
	run.Control = control
	switch {
	case v.Pause:
		if control.PauseRequested {
			return reject("not_ready", "pause already requested")
		}
		control.PauseRequested = true
		// Do not advance the attempt timestamp. A previously authorized action
		// must still record its result, even if its proposal arrives after pause.
		if run.OwnerID == "" {
			run.Status = JobPaused
		}
	case v.Resume:
		if run.Status != JobPaused || !control.PauseRequested {
			return reject("not_ready", "pause has not reached a checkpoint")
		}
		control.PauseRequested = false
		// Client time identifies this request and may be stale or ahead.
		// Only the replicated controller observation can check a lease or timer.
		observed := at
		if tx.Bucket(metadataBucket).Get(formatKey)[0] >= jobCoordinationFormat {
			observed = lifecycleTime(command)
		}
		if err := resumeJob(tx, run, observed); err != nil {
			return err
		}
	case v.GrantCallback != nil:
		if err := grantOperationCallback(tx, run, *v.GrantCallback, lifecycleTime(command)); err != nil {
			return err
		}
	case v.RevokeCallback:
		if control.Callback == nil {
			return reject("not_ready", "no operation callback grant")
		}
		control.Callback = nil
	case v.Handover != nil:
		if !validController(v.Handover.Controller) || len(v.Handover.Context) > 64<<10 {
			return reject("invalid", "handover needs a controller and at most 64 KiB of context")
		}
		control.Callback = nil
		control.Controller = v.Handover.Controller
		control.Handover = bytes.Clone(v.Handover.Context)
	case v.Phase != nil:
		if err := selectJobPhase(tx, run, *v.Phase); err != nil {
			return err
		}
	case v.Dependency != nil:
		if err := linkJobDependency(tx, s, at, run, *v.Dependency); err != nil {
			return err
		}
	}
	control.Revision++
	control.ChangedBy, control.ChangedAt = c.Actor, at
	saveJobRun(s, &before, run)
	r.Run = run
	return nil
}

func selectJobPhase(tx *bbolt.Tx, run *JobRun, phase djob.JobPhase) error {
	if run.OwnerID != "" || run.Reservation != nil || run.Status != JobPaused {
		return reject("not_ready", "phase changes require an unowned paused checkpoint")
	}
	if !validIdentity(phase.Name) {
		return reject("invalid", "a phase name is required")
	}
	if err := validateResourceIDs(phase.Resources); err != nil {
		return err
	}
	ids := slices.Clone(run.Definition.Resources)
	if run.Group != nil {
		ids = append(ids, run.Group.Resources...)
	}
	if run.Binding != nil {
		ids = append(ids, run.Binding.Resources...)
	}
	ids = append(ids, phase.Resources...)
	slices.Sort(ids)
	ids = slices.Compact(ids)
	if err := validateResourceIDs(ids); err != nil {
		return err
	}
	if err := checkRunResources(tx, run, ids); err != nil {
		return err
	}
	phase.Resources = slices.Clone(phase.Resources)
	run.Control.Phase = &phase
	run.Resources = ids
	return nil
}

func parkJob(tx *bbolt.Tx, s *jobChanges, at time.Time, c ParkJob, r *JobResult) error {
	run, err := ownedJob(tx, c.JobOwner, at)
	if err != nil {
		return err
	}
	if run.Step != c.ExpectedStep {
		return reject("step_conflict", "checkpoint changed before pausing")
	}
	if run.CancelRequested {
		return reject("cancel_requested", "cancellation takes precedence")
	}
	if !pausePending(run) || run.Status == JobPaused {
		return reject("not_ready", "pause is not pending")
	}
	if actionBlocksContinuation(run.PendingAction) {
		return reject("effect_uncertain", "cannot pause across an unresolved effect")
	}
	before := *run
	run.Status, run.LastTransition = JobPaused, at
	if len(run.Resources) == 0 {
		if !c.Quiescent {
			return reject("not_quiescent", "unowned pause requires driver cleanup")
		}
		if err := endJobAttempt(tx, s, run, at, JobPaused); err != nil {
			return err
		}
	}
	saveJobRun(s, &before, run)
	r.Run = run
	return nil
}

func resumeJob(tx *bbolt.Tx, run *JobRun, at time.Time) error {
	if run.OwnerID != "" && !at.Before(run.LeaseUntil) {
		return reject("lease_expired", "paused ownership expired")
	}
	if run.Dependency != nil && run.Dependency.Status == "" {
		run.Status = JobWaiting
		return nil
	}
	if run.WaitKey != "" || !run.WakeAt.IsZero() {
		event, err := nextJobEvent(tx, run)
		if err != nil {
			return err
		}
		if event == nil && (run.WakeAt.IsZero() || at.Before(run.WakeAt)) {
			run.Status = JobWaiting
			return nil
		}
	}
	if run.OwnerID != "" {
		run.Status = JobRunning
	} else {
		run.Status, run.ReadySince = JobReady, at
	}
	return nil
}
