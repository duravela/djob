package db

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"time"

	djob "github.com/duravela/djob/sdk/go"
	"go.etcd.io/bbolt"
)

const MaxJobDiagnosticsPage = 16

// JobDiagnosticsPage describes one replica snapshot. The continuation is
// private to the storage layer and is scoped by the Jobs API before use.
type JobDiagnosticsPage struct {
	TenantID     string                  `json:"tenant_id"`
	ObservedAt   time.Time               `json:"observed_at"`
	AppliedIndex uint64                  `json:"applied_index,string"`
	Policy       djob.JobLifecyclePolicy `json:"policy"`
	Usage        djob.JobLifecycleUsage  `json:"usage"`
	Runs         []JobDiagnostic         `json:"runs"`
	NextCursor   []byte                  `json:"-"`
}

// JobDiagnostic excludes inputs, checkpoints, action data, driver configuration,
// event bodies, handover contents and dependency results. A gate describes
// observed evidence. It never grants permission to run or retry an action.
type JobDiagnostic struct {
	TenantID            string                  `json:"tenant_id"`
	ParentID            string                  `json:"parent_id,omitempty"`
	RunID               string                  `json:"run_id"`
	DefinitionID        string                  `json:"definition_id"`
	DefinitionRevision  uint64                  `json:"definition_revision,string"`
	Handler             string                  `json:"handler"`
	GroupID             string                  `json:"group_id,omitempty"`
	WorkerRelease       string                  `json:"worker_release,omitempty"`
	Status              JobStatus               `json:"status"`
	Step                uint64                  `json:"step,string"`
	ActionCount         uint64                  `json:"action_count,string"`
	AttemptCount        uint64                  `json:"attempt_count,string"`
	CreatedAt           time.Time               `json:"created_at"`
	LastTransition      time.Time               `json:"last_transition"`
	ReadySince          time.Time               `json:"ready_since,omitzero"`
	Legacy              bool                    `json:"legacy"`
	Lifecycle           *djob.JobLifecycle      `json:"lifecycle,omitempty"`
	DeadlineCause       string                  `json:"deadline_cause,omitempty"`
	Gates               []string                `json:"gates"`
	PauseRequested      bool                    `json:"pause_requested"`
	CancelRequested     bool                    `json:"cancel_requested"`
	ControlRevision     uint64                  `json:"control_revision,string"`
	Controller          string                  `json:"controller,omitempty"`
	OwnerID             string                  `json:"owner_id,omitempty"`
	AttemptID           string                  `json:"attempt_id,omitempty"`
	LeaseUntil          time.Time               `json:"lease_until,omitzero"`
	PendingActionStatus EffectStatus            `json:"pending_action_status,omitempty"`
	WaitKey             string                  `json:"wait_key,omitempty"`
	WakeAt              time.Time               `json:"wake_at,omitzero"`
	DependencyID        string                  `json:"dependency_id,omitempty"`
	DependencyStatus    JobStatus               `json:"dependency_status,omitempty"`
	Resources           []JobDiagnosticResource `json:"resources,omitempty"`
}

type JobDiagnosticResource struct {
	ClaimNextAt   time.Time     `json:"claim_next_at,omitzero"`
	ActionNextAt  time.Time     `json:"action_next_at,omitzero"`
	Capacity      uint32        `json:"capacity"`
	InUse         uint32        `json:"in_use"`
	Blocked       uint32        `json:"blocked"`
	Maintenance   bool          `json:"maintenance"`
	ID            string        `json:"id"`
	State         ResourceState `json:"state"`
	Granted       bool          `json:"granted"`
	Held          bool          `json:"held"`
	Reserved      bool          `json:"reserved,omitempty"`
	GatewayBusy   bool          `json:"gateway_busy"`
	OwnerTenantID string        `json:"owner_tenant_id,omitempty"`
	OwnerRunID    string        `json:"owner_run_id,omitempty"`
}

// ValidContinuation checks a backend response before a cursor is exposed.
func (p JobDiagnosticsPage) ValidContinuation() bool {
	return len(p.NextCursor) == 0 || len(p.Runs) > 0 &&
		bytes.Equal(p.NextCursor, []byte(jobKey(p.TenantID, p.Runs[len(p.Runs)-1].RunID)))
}

// A continuation is the last inspected primary key, not a row number. Check
// both length prefixes even if concurrent cleanup has since removed the row.
func diagnosticRunKey(tenant string, key []byte) bool {
	start := 4 + len(tenant) + 4
	if len(key) <= start || len(key) > start+256 {
		return false
	}
	id := string(key[start:])
	return validIdentity(id) && string(key) == jobKey(tenant, id)
}

// JobDiagnostics observes one local snapshot. The caller must derive platform
// from the authenticated scope. The supplied time can flag a due clock but
// cannot stop an attempt, expire a grant or transfer a reservation.
func (q *DB) JobDiagnostics(tenant, runID string, after []byte, limit int, platform bool, now time.Time) (JobDiagnosticsPage, error) {
	if !validIdentity(tenant) || runID != "" && !validIdentity(runID) || now.IsZero() ||
		limit < 1 || limit > MaxJobDiagnosticsPage ||
		len(after) != 0 && (runID != "" || !diagnosticRunKey(tenant, after)) {
		return JobDiagnosticsPage{}, reject("invalid", "invalid job diagnostics scope, cursor or page size")
	}
	page := JobDiagnosticsPage{TenantID: tenant, ObservedAt: now.UTC(), Runs: make([]JobDiagnostic, 0, limit)}
	err := q.db.View(func(tx *bbolt.Tx) error {
		account, err := requireJobTenant(tx, tenant)
		if err != nil {
			return err
		}
		policy, err := lifecyclePolicy(tx, tenant)
		if err != nil {
			return err
		}
		usage, err := lifecycleUsage(tx, tenant)
		if err != nil {
			return err
		}
		if account.ID != tenant || policy.TenantID != tenant || usage.TenantID != tenant {
			return fmt.Errorf("inconsistent diagnostic tenant")
		}
		page.Policy, page.Usage = *policy, *usage
		if page.AppliedIndex, err = readAppliedIndex(tx); err != nil {
			return err
		}
		bucket := tx.Bucket(jobRunsBucket)
		if runID != "" {
			key := []byte(jobKey(tenant, runID))
			data := bucket.Get(key)
			if data == nil && tx.Bucket(jobDeletionBucket).Get(key) != nil {
				return reject("gone", "run was purged; inspect its deletion record")
			}
			if data == nil {
				return reject("not_found", "job run does not exist")
			}
			return page.addRun(tx, account, key, data, platform)
		}

		// Exact claim accounting uses the current payload lengths. Decode
		// one run at a time and cap total encoded run bytes per page, always
		// allowing a single large record so a cursor cannot get stuck.
		remaining := 4 << 20
		prefix := []byte(jobKey(tenant))
		cursor := bucket.Cursor()
		key, data := cursor.Seek(prefix)
		if len(after) != 0 {
			key, data = pageStart(cursor, after)
		}
		for bytes.HasPrefix(key, prefix) {
			if len(page.Runs) == limit || len(page.Runs) > 0 && len(data) > remaining {
				page.NextCursor = []byte(jobKey(tenant, page.Runs[len(page.Runs)-1].RunID))
				break
			}
			if err := page.addRun(tx, account, key, data, platform); err != nil {
				return err
			}
			remaining -= len(data)
			key, data = cursor.Next()
		}
		return nil
	})
	if err != nil {
		return JobDiagnosticsPage{}, err
	}
	return page, nil
}

func (p *JobDiagnosticsPage) addRun(tx *bbolt.Tx, tenant *JobTenant, key, data []byte, platform bool) error {
	var run JobRun
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&run); err != nil {
		return err
	}
	if run.TenantID != tenant.ID || !validIdentity(run.ID) || string(key) != jobKey(tenant.ID, run.ID) ||
		run.Definition.TenantID != tenant.ID || run.Lifecycle != nil && run.Lifecycle.Policy.TenantID != tenant.ID ||
		run.Group != nil && run.Group.TenantID != tenant.ID || validateResourceIDs(run.Resources) != nil {
		return fmt.Errorf("inconsistent diagnostic job")
	}
	d := JobDiagnostic{
		TenantID: tenant.ID, RunID: run.ID, ParentID: run.ParentID, DefinitionID: run.Definition.ID,
		DefinitionRevision: run.Definition.Revision, Handler: run.Definition.Handler, GroupID: run.Definition.GroupID,
		WorkerRelease: run.Definition.WorkerRelease, Status: run.Status, Step: run.Step,
		ActionCount: run.ActionCount, AttemptCount: run.AttemptCount, CreatedAt: run.CreatedAt,
		LastTransition: run.LastTransition, ReadySince: run.ReadySince, Legacy: run.Lifecycle == nil,
		PauseRequested: pausePending(&run), CancelRequested: run.CancelRequested,
		OwnerID: run.OwnerID, AttemptID: run.AttemptID, LeaseUntil: run.LeaseUntil,
		WaitKey: run.WaitKey, WakeAt: run.WakeAt,
	}
	if run.Control != nil {
		d.Controller, d.ControlRevision = run.Control.Controller, run.Control.Revision
	}
	if dependencyPending(&run) {
		d.DependencyID, d.DependencyStatus = run.Dependency.RunID, run.Dependency.Status
	}
	if a := run.PendingAction; a != nil {
		d.PendingActionStatus = a.Status
	}
	if l := run.Lifecycle; l != nil {
		d.Lifecycle = jobCopy(l)
		d.Lifecycle.Reason = "" // Free text belongs to the operator audit.
		d.DeadlineCause = l.ExpiryCause
		if !run.Status.Terminal() && !l.Stopped && !l.Elapsed {
			d.DeadlineCause = priorExpiryCause(&run)
		}
	}
	if err := d.explain(tx, tenant, &run, p.ObservedAt, platform); err != nil {
		return err
	}
	p.Runs = append(p.Runs, d)
	return nil
}
