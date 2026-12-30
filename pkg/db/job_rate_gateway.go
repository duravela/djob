package db

import "go.etcd.io/bbolt"

// Each legacy claim reserves at most one exchange. Reserve both units here,
// after validating the run and its owner, so even pre-StartAttempt clients
// cannot skip the action lane. An idle channel acquisition spends neither.
// Cancellation or failed delivery does not refund an admitted attempt.
func chargeGatewayClaim(tx *bbolt.Tx, command StateCommand) error {
	if tx.Bucket(metadataBucket).Get(formatKey)[0] < jobRateFormat {
		return nil
	}
	id := command.Claim.ChannelID
	if tx.Bucket(jobResourcesBucket).Get([]byte(id)) == nil {
		return nil
	}
	r, err := readRecord[JobResource](tx, jobResourcesBucket, id)
	if err != nil {
		return err
	}
	if r.Spec.ChannelID != id || r.Rate == nil {
		return nil
	}
	// Mutate only this private decoded record until both lanes admit. A
	// rejection persists its receipt without spending the other lane.
	// If both lanes are depleted, return the later retry time. Waking
	// at the earlier one would guarantee another rejected proposal.
	now := lifecycleTime(command)
	actionFirst := r.ActionNextAt.After(r.ClaimNextAt)
	if err := r.takeRate(now, actionFirst); err != nil {
		return err
	}
	if err := r.takeRate(now, !actionFirst); err != nil {
		return err
	}
	return writeRecord(tx, jobResourcesBucket, id, r)
}
