package db

import (
	"math"
	"time"

	"go.etcd.io/bbolt"
)

// Each lane permits a burst followed by one authorization per interval.
// The maximum debt (10,000 days) fits in time.Duration without rounding.
const MaxResourceRateBurst = 10000

type ResourceRatePolicy struct {
	ClaimInterval  time.Duration
	ClaimBurst     uint32
	ActionInterval time.Duration
	ActionBurst    uint32
}

func (p ResourceRatePolicy) Valid() bool {
	valid := func(i time.Duration, b uint32) bool {
		return i == 0 && b == 0 || i >= time.Millisecond && i <= 24*time.Hour && b > 0 && b <= MaxResourceRateBurst
	}
	return valid(p.ClaimInterval, p.ClaimBurst) && valid(p.ActionInterval, p.ActionBurst)
}

type SetResourceRate struct {
	ResourceID       string
	ExpectedRevision uint64
	Actor, Reason    string
	Policy           ResourceRatePolicy
}

// Use integer virtual time, equivalent to a continuously refilled token
// bucket. FullAt is the instant all issued credits have refilled. NextAt
// is the earliest instant one more credit can be issued. Keep a clock
// floor even inside a burst so backward clock steps cannot mint credit.
func (r *JobResource) takeRate(now time.Time, action bool) error {
	if r.Rate == nil {
		return nil
	}
	interval, burst, next, full, code := r.Rate.ClaimInterval, r.Rate.ClaimBurst, &r.ClaimNextAt, &r.ClaimFullAt, "resource_rate_claim"
	if action {
		interval, burst, next, full, code = r.Rate.ActionInterval, r.Rate.ActionBurst, &r.ActionNextAt, &r.ActionFullAt, "resource_rate_action"
	}
	if !r.Rate.Valid() {
		return reject("invalid", "invalid stored resource rate")
	}
	if interval == 0 {
		return nil
	}
	if now.Before(*next) {
		return &CommandRejection{Code: code, Message: "resource rate budget is not yet available", RetryAt: *next}
	}
	f := later(*full, now).Add(interval)
	if f.Year() > 9999 {
		return reject("exhausted", "rate refill exceeds the supported clock range")
	}
	*full = f
	*next = later(now, f.Add(-time.Duration(burst-1)*interval))
	return nil
}

// One action can require several independently shared resources. Report
// the latest known eligibility in the same snapshot. No staged debit,
// checkpoint or consumed event is applied if any lane refuses.
func chargeActionRates(tx *bbolt.Tx, s *jobChanges, run *JobRun, now time.Time) error {
	if tx.Bucket(metadataBucket).Get(formatKey)[0] < jobRateFormat {
		return nil
	}
	var retry *CommandRejection
	for _, id := range run.Resources {
		r, err := readRecord[JobResource](tx, jobResourcesBucket, id)
		if err != nil {
			return err
		}
		if r.Rate == nil || r.Rate.ActionInterval == 0 {
			continue
		}
		if err := r.takeRate(now, true); err != nil {
			denied, ok := err.(*CommandRejection)
			if !ok || denied.Code != "resource_rate_action" {
				return err
			}
			if retry == nil || retry.RetryAt.Before(denied.RetryAt) {
				retry = denied
			}
			continue
		}
		s.put(jobResourcesBucket, id, r)
	}
	if retry != nil {
		return retry
	}
	return nil
}

// Changing or clearing an interval never erases the previous outstanding
// debt. An unchanged lane keeps its precise refill schedule. A changed
// lane can issue a new burst only when the old bucket would be full.
func setResourceRate(tx *bbolt.Tx, s *jobChanges, cmd StateCommand, c SetResourceRate, result *JobResult) error {
	if err := validResolution(c.Actor, c.Reason); err != nil {
		return err
	}
	if !validIdentity(c.ResourceID) || !c.Policy.Valid() {
		return reject("invalid", "a rate requires a valid resource and paired interval and burst values")
	}
	r, err := readRecord[JobResource](tx, jobResourcesBucket, c.ResourceID)
	if err != nil {
		return err
	}
	if r.Revision != c.ExpectedRevision || r.Revision == math.MaxUint64 {
		return reject("revision_conflict", "resource revision changed")
	}
	if cmd.At.Before(r.LastTransition) || cmd.At.Before(r.MaintenanceChangedAt) || cmd.At.Before(r.RateChangedAt) {
		return reject("stale_time", "rate policy predates a resource transition")
	}
	var old ResourceRatePolicy
	if r.Rate != nil {
		old = *r.Rate
	}
	p := c.Policy
	if p == old {
		return reject("invalid", "rate policy requires a change")
	}
	reset := func(i time.Duration, full time.Time) time.Time {
		if i == 0 {
			return time.Time{}
		}
		return later(lifecycleTime(cmd), full)
	}
	if p.ClaimInterval != old.ClaimInterval || p.ClaimBurst != old.ClaimBurst {
		r.ClaimNextAt = reset(p.ClaimInterval, r.ClaimFullAt)
	}
	if p.ActionInterval != old.ActionInterval || p.ActionBurst != old.ActionBurst {
		r.ActionNextAt = reset(p.ActionInterval, r.ActionFullAt)
	}
	op := "set"
	r.Rate = &p
	if p == (ResourceRatePolicy{}) {
		op = "clear"
		r.Rate = nil
	}
	r.RateChangedAt = cmd.At
	r.Revision++
	s.put(jobResourcesBucket, c.ResourceID, r)
	s.put(jobResolutionsBucket, cmd.RequestID, &JobResolution{
		RequestID: cmd.RequestID, ResourceID: c.ResourceID, Actor: c.Actor, Reason: c.Reason, At: cmd.At,
		RateOperation: op, ResourceRevision: r.Revision, Rate: r.Rate,
	})
	result.Resource = r.Receipt()
	return nil
}
