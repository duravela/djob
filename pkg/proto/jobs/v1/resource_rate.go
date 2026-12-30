package jobspb

// Explicit checks presence even for disabled lanes. A policy replaces both
// limits, so omitting a lane must never implicitly disable it.
// The state machine validates interval and burst values independently.
func (p *ResourceRatePolicy) Explicit() bool {
	return p != nil && p.ClaimIntervalNs != nil && p.ClaimBurst != nil &&
		p.ActionIntervalNs != nil && p.ActionBurst != nil
}
