package server

import (
	"testing"
	"time"

	jp "github.com/duravela/djob/pkg/proto/jobs/v1"
	"github.com/duravela/djob/pkg/scheduler"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestReceiptRetentionMetricsObserveOnlyCompletedPasses(t *testing.T) {
	reg := prometheus.NewRegistry()
	cfg := scheduler.JobRetentionConfig{}
	instrumentReceiptRetention(reg, &cfg)
	require.Empty(t, gatherAdmissionMetrics(t, reg))
	cfg.ReceiptKeepFor = time.Hour
	var got scheduler.JobReceiptSweep
	cfg.OnReceiptSweep = func(s scheduler.JobReceiptSweep) { got = s }
	instrumentReceiptRetention(reg, &cfg)
	sample := scheduler.JobReceiptSweep{At: time.Unix(1500, 0), Retained: 6, Eligible: 3, InProgress: 2}
	cfg.OnReceiptSweep(sample)
	require.Equal(t, sample, got)
	metrics := gatherAdmissionMetrics(t, reg)
	require.Len(t, metrics, 4)
	for name, want := range map[string]float64{"retained_runs": 6, "eligible_runs": 3, "compacting_runs": 2, "last_scan_timestamp_seconds": 1500} {
		family := metrics["djob_job_receipt_retention_"+name]
		require.NotNil(t, family)
		require.Len(t, family.Metric, 1)
		require.Empty(t, family.Metric[0].Label)
		require.Equal(t, want, family.Metric[0].GetGauge().GetValue())
	}
}

func TestAutomaticReceiptRetentionPreservesAPIAcknowledgements(t *testing.T) {
	cfg := apiTestConfig(t.TempDir())
	cfg.APIAuth = genericCredentials()
	cfg.JobRetention.PollInterval = 10 * time.Millisecond
	cfg.JobRetention.ReceiptKeepFor = 20 * time.Millisecond
	cfg.JobRetention.DeleteBatchSize = 1
	s := startAPI(t, cfg)
	c := genericClient(t, s)
	tenantAPI(t, c, "alpha")
	definitionAPI(t, c, "alpha", "work", "sha256", "", []byte("private"))
	launch := launchAPI(t, c, "alpha", "work", "run")
	launchAck := mutateJob(t, c, "alpha/writer", launch)
	cancel := &jp.MutationRequest{Command: genericMeta("stop"), Operation: &jp.MutationRequest_Cancel{Cancel: &jp.Cancel{RunId: "run", Reason: "done"}}}
	cancelAck := mutateJob(t, c, "alpha/writer", cancel)
	mutateJob(t, c, "ops/alice", retentionAPI("alpha", "primary", 0, true, 10*time.Millisecond))
	ref := &jp.Reference{Kind: jp.Kind_RECEIPT_COMPACTION, Id: "run"}
	require.Eventually(t, func() bool {
		got, err := c.Get(genericContext("alpha/reader"), &jp.GetRequest{Reference: ref})
		return err == nil && got.GetReceiptCompaction().GetComplete()
	}, 5*time.Second, 20*time.Millisecond)
	progress := getGeneric(t, c, "alpha/reader", ref).GetReceiptCompaction()
	require.Equal(t, "djob/retention", progress.Actor)
	require.EqualValues(t, 2, progress.ReceiptsCompacted)
	require.True(t, proto.Equal(launchAck, mutateJob(t, c, "alpha/writer", launch)))
	require.True(t, proto.Equal(cancelAck, mutateJob(t, c, "alpha/writer", cancel)))
	conflict := proto.Clone(cancel).(*jp.MutationRequest)
	conflict.GetCancel().Reason = "changed"
	_, err := c.Mutate(genericContext("alpha/writer"), conflict)
	require.Equal(t, codes.AlreadyExists, status.Code(err))
}
