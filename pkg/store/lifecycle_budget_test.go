package store

import (
	"context"
	"testing"

	"github.com/duravela/djob/pkg/db"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/stretchr/testify/require"
)

func TestLifecycleRecoveryReservationWithinExistingProposalBound(t *testing.T) {
	s := &Store{}
	ordinary := db.StateCommand{Job: &db.JobCommand{Launch: &db.LaunchJob{}}}
	for range 3 {
		release, err := s.reserveStateProposal(maxProposalBytes, ordinary)
		require.NoError(t, err)
		defer release()
	}
	for _, op := range []db.JobCommand{
		{Launch: &db.LaunchJob{}},
		{Control: &db.ControlJob{Change: djob.JobControlChange{Resume: true, Cancel: &djob.JobCancellation{}}}},
		{Lifecycle: &db.LifecycleJob{Change: djob.JobLifecycleChange{Revoke: true, Adopt: true}}},
		{Advance: &db.AdvanceJob{Kind: db.JobDoAction}},
		{Signal: &db.SignalJob{}},
	} {
		_, err := s.reserveStateProposal(1, db.StateCommand{Job: &op})
		require.ErrorContains(t, err, "backpressure")
	}
	for _, op := range []db.JobCommand{
		{Cancel: &db.CancelJob{}},
		{Control: &db.ControlJob{Change: djob.JobControlChange{OperatorCancel: &djob.JobCancellation{}}}},
		{Lifecycle: &db.LifecycleJob{Change: djob.JobLifecycleChange{Revoke: true}}},
		{ExpireLifecycle: &db.ExpireJobLifecycle{}},
		{Advance: &db.AdvanceJob{Kind: db.JobComplete}},
		{CompleteAction: &db.CompleteJobAction{}},
		{Renew: &db.RenewJob{}},
		{Resolve: &db.ResolveJob{}},
		{Purge: &db.PurgeJob{}},
	} {
		cmd := db.StateCommand{Job: &op}
		release, err := s.reserveStateProposal(maxProposalBytes, cmd)
		require.NoError(t, err)
		require.Equal(t, maxPendingProposalBytes, s.pendingProposalBytes)
		_, err = s.reserveStateProposal(1, cmd)
		require.ErrorContains(t, err, "backpressure")
		release()
	}
}

func TestProposalReservePreservesChannelRecovery(t *testing.T) {
	s := &Store{pendingProposalBytes: maxPendingProposalBytes - maxProposalBytes}
	for _, cmd := range []db.StateCommand{
		{Configure: &db.ConfigureChannel{}},
		{Acquire: &db.AcquireChannel{}},
		{Claim: &db.ClaimRun{}},
		{CreateRun: &db.CreateRun{}},
		{EnqueueRun: &db.CreateRun{}},
		{Materialize: &db.MaterializeRuns{}},
		{StartAttempt: &db.StartAttempt{}},
		{ReleaseRetry: &db.ReleaseRetry{}},
	} {
		_, err := s.reserveStateProposal(1, cmd)
		require.ErrorContains(t, err, "backpressure")
	}
	for _, cmd := range []db.StateCommand{
		{Renew: &db.RenewChannel{}},
		{Drain: &db.ChannelOwner{}},
		{Release: &db.ReleaseChannel{}},
		{Expire: &db.ExpireChannel{}},
		{Finish: &db.FinishAttempt{}},
		{ResolveChannel: &db.ResolveChannel{}},
		{ResolveRun: &db.ResolveRun{}},
		{CancelRun: &db.CancelRun{}},
		{ExpireRun: &db.ExpireRun{}},
	} {
		release, err := s.reserveStateProposal(maxProposalBytes, cmd)
		require.NoError(t, err)
		require.Equal(t, maxPendingProposalBytes, s.pendingProposalBytes)
		_, err = s.reserveStateProposal(1, cmd)
		require.ErrorContains(t, err, "backpressure")
		release()
	}
}

func TestProposalReserveSharedByLegacyJobsAndConsole(t *testing.T) {
	// With no proposal channel, an admitted request stops at the cancelled
	// handoff and returns its reservation. An admission refusal comes first.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	const occupied = maxPendingProposalBytes - maxProposalBytes
	s := &Store{
		pendingProposalBytes: occupied,
		pendingReqs:          make(map[string]*pendingRequest),
		metrics:              newStoreMetrics(),
	}
	job := db.Command{Jobs: []db.Job{{ID: "legacy"}}}
	for _, kind := range []db.CommandType{db.CmdAddJobs, db.CmdAddBatchJobs} {
		job.Type = kind
		_, err := s.ProposeCommand(ctx, job)
		require.ErrorContains(t, err, "backpressure")
	}
	job.Type = db.CmdDeleteJob
	_, err := s.ProposeCommand(ctx, job)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, s.pendingReqs)
	require.Equal(t, occupied, s.pendingProposalBytes)

	for _, action := range []string{"activate", "configure", "create", "replace", "renew"} {
		_, err := s.ProposeConsoleSession(ctx, db.ConsoleSessionCommand{Action: action})
		require.ErrorContains(t, err, "backpressure", action)
	}
	for _, action := range []string{"cleanup", "revoke", "recover", "oidc_logout"} {
		_, err := s.ProposeConsoleSession(ctx, db.ConsoleSessionCommand{Action: action})
		require.ErrorIs(t, err, context.Canceled, action)
		require.Empty(t, s.pendingSessions)
		require.Equal(t, occupied, s.pendingProposalBytes)
	}
}
