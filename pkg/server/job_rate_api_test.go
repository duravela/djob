package server

import (
	"math"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/db"
	jp "github.com/duravela/djob/pkg/proto/jobs/v1"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func rateRequest(id string, revision uint64, p db.ResourceRatePolicy) *jp.MutationRequest {
	return &jp.MutationRequest{Command: genericMeta(id), Operation: &jp.MutationRequest_SetRate{SetRate: &jp.SetResourceRate{
		ResourceId: "pool", ExpectedRevision: revision, Policy: genericRate(&p), Reason: "provider request budget",
	}}}
}

func TestResourceRateRequiresExplicitPolicyAndPlatformAuthority(t *testing.T) {
	platform := &apiCredential{subject: "ops", role: APIOperator}
	p := db.ResourceRatePolicy{ClaimInterval: time.Millisecond, ClaimBurst: 1, ActionInterval: 24 * time.Hour, ActionBurst: 10000}
	for _, role := range []APIRole{APIReader, APIWriter, APICallback, APIProducer, APIOperationHint, APIWorker, APIMonitor, APIOperator} {
		_, _, err := publicJobMutation(&apiCredential{subject: "tenant", role: role, tenantID: "alpha"}, rateRequest("rate", 1, p))
		require.Equal(t, codes.PermissionDenied, status.Code(err), role)
	}
	for _, policy := range []db.ResourceRatePolicy{p, {}, {ClaimInterval: time.Second, ClaimBurst: 1}, {ActionInterval: time.Second, ActionBurst: 2}} {
		c, ref, err := publicJobMutation(platform, rateRequest("rate", 1, policy))
		require.NoError(t, err)
		require.Equal(t, jp.Kind_RESOURCE, ref.Kind)
		require.Empty(t, ref.TenantId)
		require.Equal(t, "ops", c.SetRate.Actor)
		require.Equal(t, policy, c.SetRate.Policy)
		require.False(t, c.RecoveryWork())
		require.True(t, (db.StateCommand{Job: c}).NeedsAdmission())
	}
	for _, change := range []func(*jp.MutationRequest){
		func(q *jp.MutationRequest) { q.TenantId = "alpha" },
		func(q *jp.MutationRequest) { q.GetSetRate().ResourceId = "" },
		func(q *jp.MutationRequest) { q.GetSetRate().ExpectedRevision = 0 },
		func(q *jp.MutationRequest) { q.GetSetRate().ExpectedRevision = math.MaxUint64 },
		func(q *jp.MutationRequest) { q.GetSetRate().Reason = " " },
		func(q *jp.MutationRequest) { q.GetSetRate().Reason = strings.Repeat("界", 1366) },
		func(q *jp.MutationRequest) { q.GetSetRate().Policy = nil },
		func(q *jp.MutationRequest) { q.GetSetRate().Policy = &jp.ResourceRatePolicy{} },
		func(q *jp.MutationRequest) {
			q.GetSetRate().Policy = &jp.ResourceRatePolicy{ClaimBurst: proto.Uint32(0)}
		},
		func(q *jp.MutationRequest) { q.GetSetRate().Policy.ClaimBurst = nil },
		func(q *jp.MutationRequest) { q.GetSetRate().Policy.ClaimIntervalNs = nil },
		func(q *jp.MutationRequest) { q.GetSetRate().Policy.ActionBurst = nil },
		func(q *jp.MutationRequest) { q.GetSetRate().Policy.ActionIntervalNs = nil },
		func(q *jp.MutationRequest) { q.GetSetRate().Policy.ClaimIntervalNs = proto.Int64(-1) },
		func(q *jp.MutationRequest) {
			q.GetSetRate().Policy.ActionIntervalNs = proto.Int64(int64(24*time.Hour) + 1)
		},
		func(q *jp.MutationRequest) { q.GetSetRate().Policy.ActionBurst = proto.Uint32(10001) },
		func(q *jp.MutationRequest) { q.Operation = &jp.MutationRequest_SetRate{} },
	} {
		q := rateRequest("rate", 1, p)
		change(q)
		_, _, err := publicJobMutation(platform, q)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	}
}

func TestResourceRateAcrossTransportsAndReceiptReplay(t *testing.T) {
	cfg := apiTestConfig(t.TempDir())
	cfg.APIAuth = genericCredentials()
	s := startAPI(t, cfg)
	c := genericClient(t, s)
	const op = "ops/alice"
	ref := &jp.Reference{Kind: jp.Kind_RESOURCE, Id: "pool"}
	get := func() *jp.Resource { return getGeneric(t, c, op, ref).GetResource() }
	mutateJob(t, c, op, &jp.MutationRequest{Command: genericMeta("pool"), Operation: &jp.MutationRequest_PutResource{PutResource: &jp.PutResource{
		Spec: &jp.ResourceSpec{Id: "pool", Duplex: "none", Capacity: 2},
	}}})
	p := db.ResourceRatePolicy{ClaimInterval: 1000001, ClaimBurst: 2, ActionInterval: 24 * time.Hour, ActionBurst: 3}
	set := rateRequest("rate", 1, p)
	_, err := c.Mutate(genericContext("alpha/operator"), set)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	code, body := genericHTTP(t, s, "/api/jobs/v1/mutate", genericToken(op), set, map[string]string{"Grpc-Metadata-Actor": "untrusted"})
	require.Equal(t, http.StatusOK, code, string(body))
	var ack jp.MutationResponse
	require.NoError(t, protojson.Unmarshal(body, &ack))
	require.Equal(t, "rate_set", ack.Status)
	require.EqualValues(t, 2, ack.Revision)
	require.True(t, proto.Equal(&ack, mutateJob(t, c, op, set)))
	r := get()
	require.True(t, proto.Equal(set.GetSetRate().Policy, r.Rate))
	require.True(t, proto.Equal(set.Command.At, r.RateChangedAt))
	require.NotNil(t, r.ClaimNextAt)
	require.NotNil(t, r.ActionNextAt)
	page, err := c.List(genericContext(op), &jp.ListRequest{Kind: jp.Kind_RESOURCE})
	require.NoError(t, err)
	require.Len(t, page.Records, 1)
	require.True(t, proto.Equal(r, page.Records[0].GetResource()))
	// A valid nonzero pair is still a partial replacement. Neither transport
	// may infer zeros for the other pair and remove an existing limit.
	for _, partial := range []*jp.ResourceRatePolicy{
		{ClaimIntervalNs: proto.Int64(1000000), ClaimBurst: proto.Uint32(1)},
		{ActionIntervalNs: proto.Int64(1000000), ActionBurst: proto.Uint32(1)},
	} {
		edit := rateRequest("partial", 2, p)
		edit.GetSetRate().Policy = partial
		_, err = c.Mutate(genericContext(op), edit)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
		require.Contains(t, status.Convert(err).Message(), "all four")
		code, _ := genericHTTP(t, s, "/api/jobs/v1/mutate", genericToken(op), edit, nil)
		require.Equal(t, http.StatusBadRequest, code)
		require.True(t, proto.Equal(r, get()))
	}
	_, err = c.Mutate(genericContext(op), maintenanceRequest("stale", 1, true))
	require.Equal(t, codes.Aborted, status.Code(err))
	mutateJob(t, c, op, maintenanceRequest("hold", 2, true))
	require.NotNil(t, get().Maintenance)
	_, err = c.Mutate(genericContext(op), rateRequest("stale-clear", 2, db.ResourceRatePolicy{}))
	require.Equal(t, codes.Aborted, status.Code(err))
	clear := rateRequest("clear", 3, db.ResourceRatePolicy{})
	empty := proto.Clone(clear).(*jp.MutationRequest)
	empty.GetSetRate().Policy = &jp.ResourceRatePolicy{}
	code, _ = genericHTTP(t, s, "/api/jobs/v1/mutate", genericToken(op), empty, nil)
	require.Equal(t, http.StatusBadRequest, code)
	require.True(t, proto.Equal(get().Rate, r.Rate))
	off := mutateJob(t, c, op, clear)
	require.Equal(t, "rate_cleared", off.Status)
	require.EqualValues(t, 4, off.Revision)
	require.True(t, proto.Equal(&ack, mutateJob(t, c, op, set)))
	after := get()
	require.NotNil(t, after.Maintenance)
	require.Nil(t, after.Rate)
	require.Nil(t, after.ClaimNextAt)
	require.Nil(t, after.ActionNextAt)
	require.EqualValues(t, 4, after.Revision)
	for _, tc := range []struct {
		id, operation string
		revision      uint64
		policy        *jp.ResourceRatePolicy
	}{
		{"rate", "set", 2, r.Rate}, {"clear", "clear", 4, nil},
	} {
		auditRef := &jp.Reference{Kind: jp.Kind_RESOLUTION, Id: tc.id}
		audit := getGeneric(t, c, op, auditRef).GetResolution()
		require.Equal(t, op, audit.Actor)
		require.Equal(t, "pool", audit.ResourceId)
		require.Equal(t, tc.operation, audit.RateOperation)
		require.Equal(t, tc.revision, audit.ResourceRevision)
		require.True(t, proto.Equal(tc.policy, audit.Rate))
		require.Equal(t, set.GetSetRate().Reason, audit.Reason)
		_, err := c.Get(genericContext("beta/operator"), &jp.GetRequest{Reference: auditRef})
		require.Equal(t, codes.NotFound, status.Code(err))
	}
}

func TestResourceRateAcknowledgementBindsPolicyAndRevision(t *testing.T) {
	policy := db.ResourceRatePolicy{ActionInterval: time.Minute, ActionBurst: 3}
	match := func(requested db.ResourceRatePolicy, stored *db.ResourceRatePolicy, revision uint64) bool {
		ack := &jp.MutationResponse{Reference: &jp.Reference{Kind: jp.Kind_RESOURCE, Id: "pool"}}
		job := &db.JobCommand{SetRate: &db.SetResourceRate{ResourceID: "pool", ExpectedRevision: 7, Policy: requested}}
		result := &db.JobResult{Resource: &db.JobResource{Spec: db.ResourceSpec{ID: "pool"}, Revision: revision, Rate: stored}}
		return jobAcknowledgement(ack, result, job)
	}
	off := db.ResourceRatePolicy{}
	require.True(t, match(policy, &policy, 8))
	require.True(t, match(off, nil, 8))
	require.False(t, match(policy, &policy, 7))
	require.False(t, match(policy, nil, 8))
	require.False(t, match(policy, &db.ResourceRatePolicy{ActionInterval: time.Minute, ActionBurst: 4}, 8))
	require.False(t, match(off, &policy, 8))
	require.False(t, match(off, &off, 8))
}
