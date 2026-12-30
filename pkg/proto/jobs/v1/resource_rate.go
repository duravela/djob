package jobspb

// Explicit reports whether the request contains a policy or an intentional
// clear. An omitted or empty submessage must never remove an existing limit.
// The state machine validates interval and burst values independently.
func (p *ResourceRatePolicy) Explicit() bool {
	return p != nil && (p.GetClaimIntervalNs() != 0 || p.GetClaimBurst() != 0 ||
		p.GetActionIntervalNs() != 0 || p.GetActionBurst() != 0 ||
		p.ClaimIntervalNs != nil && p.ClaimBurst != nil && p.ActionIntervalNs != nil && p.ActionBurst != nil)
}
