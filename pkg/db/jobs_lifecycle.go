package db

import (
	"bytes"
	"fmt"
	"math"
	"time"

	djob "github.com/duravela/djob/sdk/go"
	"go.etcd.io/bbolt"
)

type LifecycleJob struct {
	TenantID, RunID, Actor string
	Change                 djob.JobLifecycleChange
}

type ExpireJobLifecycle struct {
	TenantID, RunID  string
	ExpectedRevision uint64
	Deadline         time.Time
	// CheckClaimBudget requires current proof of an impossible, unowned
	// ready claim. A regular clock sweep still requires a due deadline.
	CheckClaimBudget bool `json:",omitempty"`
}

var (
	jobLifecycleVersionKey     = []byte("job_lifecycle_version")
	jobLifecyclePolicyBucket   = []byte("job_lifecycle_policy")
	jobLifecycleDueBucket      = []byte("job_lifecycle_due")
	jobLifecycleUsageBucket    = []byte("job_lifecycle_usage")
	jobLifecycleTreeBucket     = []byte("job_lifecycle_tree")
	jobLifecycleRetainedBucket = []byte("job_lifecycle_retained")
	jobLifecycleBlockedBucket  = []byte("job_lifecycle_blocked")
	jobLifecycleBuckets        = [][]byte{jobLifecyclePolicyBucket, jobLifecycleDueBucket, jobLifecycleUsageBucket, jobLifecycleTreeBucket, jobLifecycleRetainedBucket, jobLifecycleBlockedBucket}
)

func initializeJobLifecycle(tx *bbolt.Tx) error {
	meta := tx.Bucket(metadataBucket)
	v := meta.Get(jobLifecycleVersionKey)
	active := meta.Get(formatKey)[0] >= 21
	if (active || v != nil) && !bytes.Equal(v, []byte{1}) {
		return fmt.Errorf("missing or unsupported job lifecycle version")
	}
	for _, name := range jobLifecycleBuckets {
		b := tx.Bucket(name)
		if v != nil && b == nil {
			return fmt.Errorf("missing lifecycle bucket %q", name)
		}
		if !active && b != nil && b.Stats().KeyN != 0 {
			return fmt.Errorf("lifecycle state without activated format")
		}
		if _, err := tx.CreateBucketIfNotExists(name); err != nil {
			return err
		}
	}
	return meta.Put(jobLifecycleVersionKey, []byte{1})
}

func lifecycleTime(c StateCommand) time.Time {
	if !c.JobObservedAt.IsZero() {
		return c.JobObservedAt.UTC()
	}
	// Deterministic direct FSM embeddings supply their own trusted clock.
	return c.At.UTC()
}

func lifecyclePolicy(tx *bbolt.Tx, tenant string) (*djob.JobLifecyclePolicy, error) {
	if tx.Bucket(jobLifecyclePolicyBucket).Get([]byte(tenant)) == nil {
		p := djob.DefaultJobLifecyclePolicy()
		p.TenantID = tenant
		return &p, nil
	}
	return readRecord[djob.JobLifecyclePolicy](tx, jobLifecyclePolicyBucket, tenant)
}

func lifecycleUsage(tx *bbolt.Tx, tenant string) (*djob.JobLifecycleUsage, error) {
	if tx.Bucket(jobLifecycleUsageBucket).Get([]byte(tenant)) == nil {
		return &djob.JobLifecycleUsage{TenantID: tenant}, nil
	}
	return readRecord[djob.JobLifecycleUsage](tx, jobLifecycleUsageBucket, tenant)
}

func (q *DB) GetJobLifecyclePolicy(tenant string) (p *djob.JobLifecyclePolicy, err error) {
	err = q.db.View(func(tx *bbolt.Tx) error {
		if _, err := requireJobTenant(tx, tenant); err != nil {
			return err
		}
		p, err = lifecyclePolicy(tx, tenant)
		return err
	})
	return
}
func (q *DB) GetJobLifecycleUsage(tenant string) (u *djob.JobLifecycleUsage, err error) {
	err = q.db.View(func(tx *bbolt.Tx) error {
		if _, err := requireJobTenant(tx, tenant); err != nil {
			return err
		}
		u, err = lifecycleUsage(tx, tenant)
		return err
	})
	return
}

func (q *DB) ListDueJobLifecycles(at time.Time, after []byte, limit int) (JobRunPage, error) {
	return q.listTimedJobs(jobLifecycleDueBucket, at, after, limit)
}

func validateLifecyclePolicy(p djob.JobLifecyclePolicy) error {
	switch p.Class {
	case "finite":
		if p.GrantDefinitionID != "" {
			return reject("invalid", "finite policy cannot issue extensions")
		}
	case "renewable", "continuous":
		if !validIdentity(p.GrantDefinitionID) {
			return reject("invalid", "non-finite grants require an eligible definition")
		}
	default:
		return reject("invalid", "unknown job lifecycle class")
	}
	for _, d := range []time.Duration{p.MaxLifetime, p.MaxIdleTime, p.MaxPauseTime, p.MaxResourceHoldTime, p.MinPollInterval} {
		if d <= 0 || d > 365*24*time.Hour {
			return reject("invalid", "lifecycle times must be positive and at most one year")
		}
	}
	for _, n := range []uint64{p.MaxActions, p.MaxAttempts, p.MaxSteps, p.MaxHistoryBytes, p.MaxRunning, p.MaxPaused, p.MaxPending, p.MaxHeldResources, p.MaxTenantActions, p.MaxTenantHistoryBytes} {
		if n == 0 {
			return reject("invalid", "lifecycle limits must be positive")
		}
	}
	return nil
}

func newLifecycle(p djob.JobLifecyclePolicy, run *JobRun, now time.Time) *djob.JobLifecycle {
	if run.ParentID != "" || p.GrantDefinitionID != run.Definition.ID {
		p.Class, p.GrantDefinitionID = "finite", ""
	}
	return &djob.JobLifecycle{Policy: p, RootID: run.ID, Revision: 1, StartedAt: now, LastProgress: now, ExpiresAt: now.Add(p.MaxLifetime)}
}

func changeLifecycle(tx *bbolt.Tx, s *jobChanges, cmd StateCommand, c LifecycleJob, r *JobResult) error {
	if err := validResolution(c.Actor, c.Change.Reason); err != nil {
		return err
	}
	if _, err := requireJobTenant(tx, c.TenantID); err != nil {
		return err
	}
	v := c.Change
	count := 0
	for _, yes := range []bool{v.Policy != nil, v.Extend != 0, v.Revoke, v.Adopt} {
		if yes {
			count++
		}
	}
	if count != 1 || v.Extend < 0 || (v.Policy != nil) != (c.RunID == "") {
		return reject("invalid", "select exactly one lifecycle operation with matching scope")
	}
	now := lifecycleTime(cmd)
	current, err := lifecyclePolicy(tx, c.TenantID)
	if err != nil {
		return err
	}
	audit := &JobResolution{RequestID: cmd.RequestID, TenantID: c.TenantID, RunID: c.RunID, Actor: c.Actor, Reason: v.Reason, At: now}
	if v.Policy != nil {
		p := *v.Policy
		if p.TenantID != "" && p.TenantID != c.TenantID || p.Revision != 0 && p.Revision != v.ExpectedRevision {
			return reject("invalid", "policy tenant or revision mismatch")
		}
		if err := validateLifecyclePolicy(p); err != nil {
			return err
		}
		if current.Revision != v.ExpectedRevision || current.Revision == math.MaxUint64 {
			return reject("revision_conflict", "lifecycle policy changed")
		}
		p.TenantID, p.Revision = c.TenantID, current.Revision+1
		audit.LifecycleOperation, audit.LifecycleRevision = "policy", p.Revision
		audit.LifecyclePolicy = &p
		s.put(jobLifecyclePolicyBucket, c.TenantID, &p)
		r.LifecyclePolicy = &p
	} else {
		if !validIdentity(c.RunID) {
			return reject("invalid", "run identity required")
		}
		run, err := readRecord[JobRun](tx, jobRunsBucket, jobKey(c.TenantID, c.RunID))
		if err != nil {
			return err
		}
		if run.Status.Terminal() || run.CancelRequested {
			return reject("not_ready", "run has already stopped")
		}
		before := *run
		l := run.Lifecycle
		if v.Adopt {
			if l != nil || v.ExpectedRevision != 0 {
				return reject("revision_conflict", "run already governed or revision changed")
			}
			run.Lifecycle = newLifecycle(*current, run, now)
			audit.LifecycleOperation = "adopt"
		} else {
			if l == nil || l.Revision != v.ExpectedRevision || l.Revision == math.MaxUint64 {
				return reject("revision_conflict", "lifecycle grant changed")
			}
			run.Lifecycle = jobCopy(l)
			if v.Revoke {
				stopLifecycle(run, now, v.Reason)
				audit.LifecycleOperation = "revoke"
			} else {
				if l.Stopped || l.Elapsed || !now.Before(l.Deadline) {
					return reject("lifecycle_expired", "a stopped or elapsed grant cannot be revived")
				}
				if l.Policy.Class == "finite" || current.Class != l.Policy.Class || current.GrantDefinitionID != run.Definition.ID || run.ParentID != "" {
					return reject("resource_denied", "this definition has no current extension authority")
				}
				until := l.ExpiresAt.Add(v.Extend)
				if until.After(now.Add(min(l.Policy.MaxLifetime, current.MaxLifetime))) || until.Year() > 9999 {
					return reject("lifecycle_limit", "extension exceeds the permitted grant window")
				}
				// Renewable work gets at most one additional full window in all.
				// Continuous work still requires a new operator grant each window.
				if l.Policy.Class == "renewable" && until.After(l.StartedAt.Add(2*l.Policy.MaxLifetime)) {
					return reject("lifecycle_limit", "renewable run reached its absolute lifetime")
				}
				run.Lifecycle.ExpiresAt = until
				run.Lifecycle.Revision++
				audit.LifecycleOperation = "extend"
			}
		}
		audit.LifecycleRevision, audit.LifecycleExpiresAt = run.Lifecycle.Revision, run.Lifecycle.ExpiresAt
		audit.Status = run.Status
		saveJobRun(s, &before, run)
		r.Run = run
	}
	s.put(jobResolutionsBucket, cmd.RequestID, audit)
	return nil
}

// A cancellation, lease expiry or terminal decision can win consensus before
// the maintenance sweep. Apply the same stop before writing attempt records,
// terminal indexes or dependent notifications.
func stopIfElapsed(run *JobRun, cmd StateCommand) {
	l := run.Lifecycle
	if l != nil && !l.Stopped && (l.Elapsed || !lifecycleTime(cmd).Before(l.Deadline)) {
		run.Lifecycle = jobCopy(l)
		stopLifecycle(run, lifecycleTime(cmd), "job lifecycle expired")
	}
}

// An owned job keeps its existing authority to record results and quiesce.
// Dropping an owner here would make a non-reconstructible session reusable.
func stopLifecycle(run *JobRun, now time.Time, reason string) {
	l := run.Lifecycle
	l.Stopped, l.Reason = true, reason
	if l.Revision < math.MaxUint64 {
		l.Revision++
	}
	if !run.CancelRequested {
		run.CancelRequested, run.CancelRequestedAt, run.CancelReason = true, now, reason
	}
	if run.OwnerID == "" {
		run.Status, run.LastTransition = JobCancelled, later(now, run.LastTransition)
		if run.ActionCount > 0 {
			run.Status, run.Error = JobUnknown, reason
		}
	}
}

func expireLifecycle(tx *bbolt.Tx, s *jobChanges, cmd StateCommand, c ExpireJobLifecycle, r *JobResult) error {
	if !validIdentity(c.TenantID) || !validIdentity(c.RunID) || c.Deadline.IsZero() {
		return reject("invalid", "expiry requires the observed run and deadline")
	}
	run, err := readRecord[JobRun](tx, jobRunsBucket, jobKey(c.TenantID, c.RunID))
	if err != nil {
		return err
	}
	l := run.Lifecycle
	now := lifecycleTime(cmd)
	if l == nil || l.Stopped || run.Status.Terminal() || l.Revision != c.ExpectedRevision || !l.Deadline.Equal(c.Deadline) ||
		(c.CheckClaimBudget && !exhaustedReadyRun(run)) || (!c.CheckClaimBudget && now.Before(l.Deadline)) {
		return reject("not_due", "grant or deadline changed or is not due")
	}
	before := *run
	run.Lifecycle = jobCopy(l)
	if c.CheckClaimBudget && now.Before(l.Deadline) {
		run.Lifecycle.Elapsed, run.Lifecycle.Deadline = true, now
	}
	stopLifecycle(run, now, "job lifecycle expired")
	saveJobRun(s, &before, run)
	r.Run = run
	return nil
}
