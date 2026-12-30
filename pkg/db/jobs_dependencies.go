package db

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	djob "github.com/duravela/djob/sdk/go"
	"go.etcd.io/bbolt"
)

// Bound the work added to one Raft entry. A run can have one unresolved
// prerequisite. A prerequisite can wake at most this many parents atomically.
const (
	maxJobDependents  = 8
	maxDependencyWalk = 32
)

func (s *jobChanges) saveDependents(run *JobRun) {
	*s = append(*s, jobWrite{
		bucket: jobRunsBucket, key: jobKey(run.TenantID, run.ID),
		value: run, dependentsOnly: true,
	})
}

func dependencyPending(run *JobRun) bool {
	return run.Dependency != nil && run.Dependency.ConsumedAt.IsZero()
}

// The caller checks the parent's control revision and authorization, and saves
// its final state. The child's admission and both ends of the edge are staged
// alongside it, including quota, release and configuration accounting.
func linkJobDependency(tx *bbolt.Tx, s *jobChanges, at time.Time, run *JobRun, req djob.DependencyRequest) error {
	if !validIdentity(req.RunID) || (req.DefinitionID == "") != (req.DefinitionRevision == 0) ||
		(req.DefinitionID != "" && !validIdentity(req.DefinitionID)) {
		return reject("invalid", "a prerequisite needs a run ID and either both or neither of definition and revision")
	}
	if req.RunID == run.ID {
		return reject("dependency_cycle", "a run cannot wait for itself")
	}
	if run.OwnerID != "" || run.Reservation != nil || run.PendingAction != nil || run.CancelRequested || dependencyPending(run) ||
		(run.Status != JobReady && run.Status != JobPaused && run.Status != JobWaiting) ||
		!run.WakeAt.IsZero() || (run.WaitKey != "" && run.WaitKey != djob.DependencyWaitKey) {
		return reject("not_ready", "dependency requires an unowned checkpoint without an outstanding wait or effect")
	}
	if run.WaitKey != "" {
		event, err := nextJobEvent(tx, run)
		if err != nil {
			return err
		}
		if event != nil {
			return reject("not_ready", "a queued event already satisfies this wait")
		}
	}

	var child *JobRun
	if req.DefinitionID != "" {
		var result JobResult
		err := launchJob(tx, s, at, LaunchJob{
			TenantID: run.TenantID, RunID: req.RunID,
			DefinitionID: req.DefinitionID, DefinitionRevision: req.DefinitionRevision,
		}, &result)
		if err != nil {
			return err
		}
		// launchJob staged this exact pointer. Keep a single write to the run.
		child = result.Run
		child.ParentID = run.ID
		if run.Control != nil && run.Control.Controller != "" {
			child.Control = &djob.JobControlState{Controller: run.Control.Controller, Revision: 1, ChangedBy: run.Control.Controller, ChangedAt: at}
		}
	} else {
		var err error
		child, err = readRecord[JobRun](tx, jobRunsBucket, jobKey(run.TenantID, req.RunID))
		if err != nil {
			return err
		}
		if err := checkDependencyChain(tx, run, child); err != nil {
			return err
		}
	}

	run.Dependency = &djob.JobDependency{
		RunID: child.ID, DefinitionID: child.Definition.ID,
		DefinitionRevision: child.Definition.Revision, LinkedAt: at,
	}
	run.WaitKey = ""
	if run.Status != JobPaused {
		run.Status = JobWaiting
	}
	if knownTerminalJob(child) {
		notifyDependency(run, child)
		return nil
	}
	if len(child.Dependents) >= maxJobDependents {
		return reject("dependency_limit", "too many waiting parents for this prerequisite")
	}
	child.Dependents = append(child.Dependents, run.ID)
	if req.DefinitionID == "" {
		// Linking never moves another run's lease, step, or transition clock.
		s.saveDependents(child)
	}
	return nil
}

// Follow the single outstanding edge in the transaction's current snapshot.
// Refuse a longer walk instead of guessing that the remaining graph is safe.
func checkDependencyChain(tx *bbolt.Tx, parent, current *JobRun) error {
	for n := 0; dependencyPending(current) && current.Dependency.Status == ""; n++ {
		if current.Dependency.RunID == parent.ID {
			return reject("dependency_cycle", "dependency would create a cycle")
		}
		if n >= maxDependencyWalk {
			return reject("dependency_limit", "prerequisite chain exceeds the walk limit")
		}
		var err error
		current, err = readRecord[JobRun](tx, jobRunsBucket, jobKey(parent.TenantID, current.Dependency.RunID))
		if err != nil {
			return err
		}
	}
	return nil
}

func notifyDependency(parent, child *JobRun) {
	d := parent.Dependency
	d.Status, d.Step, d.CompletedAt = child.Status, child.Step, child.LastTransition
	d.Result, d.Error = bytes.Clone(child.Result), child.Error
	if parent.Status == JobWaiting {
		parent.Status = JobReady
		parent.ReadySince = later(d.LinkedAt, d.CompletedAt)
	}
}

// Run after the transition has been staged and before accounting. All terminal
// paths pass here, including expiry, cancellation and operator resolution. An
// uncertain outcome keeps the edge live. A cancelled parent detaches without
// exercising cancellation authority over its prerequisite.
func settleJobDependencies(tx *bbolt.Tx, s *jobChanges) error {
	for _, w := range *s {
		if w.remove || !bytes.Equal(w.bucket, jobRunsBucket) {
			continue
		}
		run := w.value.(*JobRun)
		if !knownTerminalJob(run) && !(run.Status == JobUnknown && run.Lifecycle != nil && run.Lifecycle.Stopped) {
			continue
		}
		if dependencyPending(run) && run.Dependency.Status == "" {
			key := jobKey(run.TenantID, run.Dependency.RunID)
			child, err := readRecord[JobRun](tx, jobRunsBucket, key)
			if err != nil {
				return err
			}
			i := slices.Index(child.Dependents, run.ID)
			if i < 0 {
				return fmt.Errorf("missing reverse job dependency")
			}
			child.Dependents = slices.Delete(child.Dependents, i, i+1)
			s.saveDependents(child)
			run.Dependency = nil
		}
		if !knownTerminalJob(run) {
			// A stopped parent no longer consumes its own prerequisite, but
			// cannot notify its dependents until its outcome is resolved.
			continue
		}
		for _, id := range run.Dependents {
			parent, err := readRecord[JobRun](tx, jobRunsBucket, jobKey(run.TenantID, id))
			if err != nil {
				return err
			}
			if !dependencyPending(parent) || parent.Dependency.RunID != run.ID || parent.Dependency.Status != "" ||
				(parent.Status != JobWaiting && parent.Status != JobPaused) || parent.OwnerID != "" {
				return fmt.Errorf("inconsistent reverse job dependency")
			}
			before := *parent
			notifyDependency(parent, run)
			saveJobRun(s, &before, parent)
		}
		run.Dependents = nil
	}
	return nil
}

// The one completion slot belongs to the parent run. No producer can forge an
// event with an empty key, and a full inbox cannot prevent a child from exiting.
// Reconstruct the same event on every read until the parent advances its step.
func dependencyEvent(run *JobRun) (*JobEvent, error) {
	d := run.Dependency
	if d.Status == "" {
		return nil, nil
	}
	data, err := json.Marshal(d)
	if err != nil {
		return nil, err
	}
	return &JobEvent{TenantID: run.TenantID, RunID: run.ID, ID: d.RunID, Data: data, At: d.CompletedAt}, nil
}

func consumeDependency(run *JobRun, at time.Time, c AdvanceJob) error {
	if c.EventID == "" && c.Kind == JobComplete && c.Status != JobSucceeded {
		return nil
	}
	if run.Dependency.Status == "" || c.EventID != run.Dependency.RunID {
		return reject("event_conflict", "checkpoint needs the current dependency completion")
	}
	run.Dependency.ConsumedAt = at
	run.Dependency.Result, run.Dependency.Error = nil, ""
	return nil
}
