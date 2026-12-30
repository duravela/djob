package server

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/duravela/djob/pkg/db"
	jp "github.com/duravela/djob/pkg/proto/jobs/v1"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

func TestJobIngressEnforcesAllScopes(t *testing.T) {
	for _, scope := range []string{"subject", "tenant", "global"} {
		for _, kind := range []string{"requests", "bytes", "concurrent"} {
			t.Run(scope+"/"+kind, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					cfg := DefaultJobIngressConfig()
					first := &apiCredential{tenantID: "alpha", subject: "writer"}
					second := *first
					limit := &cfg.Subject
					switch scope {
					case "tenant":
						limit = &cfg.Tenant
						second.subject = "reader"
					case "global":
						limit = &cfg.Global
						second.tenantID = "beta"
					}
					switch kind {
					case "requests":
						limit.RequestsPerSecond = 1
					case "bytes":
						limit.BytesPerSecond = maxAPIRequestBytes
					case "concurrent":
						limit.Concurrent = 1
					}
					lane := newJobLane(cfg)
					release := lane.acquire(first, first.tenantID, maxAPIRequestBytes)
					require.NotNil(t, release)
					require.Nil(t, lane.acquire(&second, second.tenantID, 1))
					release()
					if kind != "concurrent" {
						require.Nil(t, lane.acquire(&second, second.tenantID, 1))
						time.Sleep(time.Second)
					}
					release = lane.acquire(&second, second.tenantID, 1)
					require.NotNil(t, release)
					release()
				})
			})
		}
	}
}

func TestJobIngressRefusalDoesNotConsumeSharedBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := DefaultJobIngressConfig()
		cfg.Global.RequestsPerSecond = 3
		cfg.Tenant.RequestsPerSecond = 2
		cfg.Subject.RequestsPerSecond = 1
		l := newJobLane(cfg)
		admit := func(tenant, subject string) bool {
			done := l.acquire(&apiCredential{tenantID: tenant, subject: subject}, tenant, 1)
			if done == nil {
				return false
			}
			done()
			return true
		}
		require.True(t, admit("a", "writer"))
		require.False(t, admit("a", "writer"))
		require.True(t, admit("a", "reader"))
		require.False(t, admit("a", "other"))
		require.True(t, admit("b", "writer"))
		require.False(t, admit("b", "reader"))
	})
}

func TestJobIngressBoundedIdentityChurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := DefaultJobIngressConfig()
		cfg.MaxKeys = 1
		l := newJobLane(cfg)
		one := &apiCredential{tenantID: "a", subject: "writer"}
		two := &apiCredential{tenantID: "b", subject: "writer"}
		done := l.acquire(one, "a", 1)
		require.NotNil(t, done)
		time.Sleep(2 * time.Second)
		require.Nil(t, l.acquire(two, "b", 1), "cannot evict an active request")
		done()
		require.Nil(t, l.acquire(two, "b", 1), "cannot discard a partly spent budget")
		time.Sleep(time.Second)
		done = l.acquire(two, "b", 1)
		require.NotNil(t, done)
		done()
		require.Len(t, l.tenants.keys, 1)
		require.Len(t, l.subjects.keys, 1)
		require.Equal(t, 1, l.tenants.idle.Len())
		require.Equal(t, 1, l.subjects.idle.Len())
	})
}

// Deliberately retain one admitted call while exercising all actual wire
// surfaces. No delays or request bursts are needed to hit the exact limit.
func TestJobIngressSharedAcrossTransportsAndRecovery(t *testing.T) {
	cfg := apiTestConfig(t.TempDir())
	cfg.APIAuth = genericCredentials()
	cfg.JobIngress = DefaultJobIngressConfig()
	cfg.JobIngress.Tenant.Concurrent = 1
	s := startAPI(t, cfg)
	c := genericClient(t, s)
	tenantAPI(t, c, "alpha")
	tenantAPI(t, c, "beta")
	definitionAPI(t, c, "alpha", "work", "sha256", "", nil)
	launchAPI(t, c, "alpha", "work", "r")
	writer := &apiCredential{tenantID: "alpha", subject: "alpha/writer", role: APIWriter}
	done, err := s.jobs.admitJob(t.Context(), writer, "alpha", 1, false)
	require.NoError(t, err)
	ref := &jp.GetRequest{Reference: &jp.Reference{Kind: jp.Kind_RUN, Id: "r"}}
	var trailer metadata.MD
	_, err = c.Get(genericContext("alpha/reader"), ref, grpc.Trailer(&trailer))
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	require.Equal(t, []string{"1"}, trailer.Get("retry-after"))
	_, err = c.List(genericContext("alpha/reader"), &jp.ListRequest{Kind: jp.Kind_RUN})
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	_, err = c.List(genericContext("beta/reader"), &jp.ListRequest{Kind: jp.Kind_RUN})
	require.NoError(t, err)
	q := &jp.MutationRequest{Command: genericMeta("same-request"), Operation: &jp.MutationRequest_Signal{
		Signal: &jp.Signal{RunId: "r", EventId: "one", Key: "event"},
	}}
	_, err = c.Mutate(genericContext("alpha/writer"), q)
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	_, err = c.Mutate(genericContext("alpha/reader"), q)
	require.Equal(t, codes.PermissionDenied, status.Code(err), "overload cannot change authorization")
	input, err := protojson.Marshal(q)
	require.NoError(t, err)
	meta, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(genericMeta("control"))
	require.NoError(t, err)
	paths := map[string]string{
		"/api/jobs/v1/mutate":       string(input),
		"/djob.jobs.v1.Jobs/Mutate": string(input),
		"/api/jobs/v1/get":          `{"reference":{"kind":"RUN","id":"r"}}`,
		"/api/jobs/v1/result":       `{"reference":{"kind":"RUN","id":"r"}}`,
		"/api/jobs/v1/list":         `{"kind":"RUN"}`,
		"/api/jobs/v1/control":      fmt.Sprintf(`{"run_id":"r","command":%s,"change":{"pause":true}}`, meta),
		"/api/jobs/v1/lifecycle":    `{"run_id":"r"}`,
		"/api/jobs/v1/interaction":  `{"run_id":"r"}`,
		"/api/jobs/v1/wait":         `{"run_id":"r"}`,
	}
	for path, data := range paths {
		r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+s.HTTPAddr()+path, strings.NewReader(data))
		require.NoError(t, err)
		r.Header.Set("Authorization", "Bearer "+genericToken("alpha/writer"))
		r.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(r)
		require.NoError(t, err)
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		require.NoError(t, err)
		require.Equal(t, http.StatusTooManyRequests, resp.StatusCode, "%s %s", path, body)
		require.Equal(t, "1", resp.Header.Get("Retry-After"), path)
	}
	// The ingress refusal happened before Raft. Even a different payload
	// can use the original request identity for its first committed command.
	q.GetSignal().Data = []byte("accepted")
	mutateJob(t, c, "alpha/callback", q)
	mutateJob(t, c, "alpha/writer", &jp.MutationRequest{Command: genericMeta("cancel"), Operation: &jp.MutationRequest_Cancel{Cancel: &jp.Cancel{RunId: "r"}}})
	done()
	r, err := c.Get(genericContext("alpha/reader"), ref)
	require.NoError(t, err)
	require.Equal(t, string(db.JobCancelled), r.GetRun().Status)
	metrics := scrapeMetrics(t, s)
	require.Equal(t, float64(3+len(paths)), metricValue(t, metrics, "djob_job_ingress_refused_total", "kind", "ordinary"))
	require.Zero(t, metricValue(t, metrics, "djob_job_ingress_refused_total", "kind", "cancellation"))
}

func TestJobIngressIndependentRecoveryCapacity(t *testing.T) {
	cfg := DefaultJobIngressConfig()
	cfg.Global.Concurrent = 1
	g, err := newJobIngress(cfg)
	require.NoError(t, err)
	s := &jobsServer{ingress: g}
	for _, tc := range []struct {
		role     APIRole
		recovery bool
	}{{APIWriter, false}, {APIWriter, true}, {APIOperator, true}, {APICallback, false}} {
		p := &apiCredential{tenantID: "a", subject: "one", role: tc.role}
		done, err := s.admitJob(t.Context(), p, "a", 1, tc.recovery)
		require.NoError(t, err)
		defer done()
		_, err = s.admitJob(t.Context(), p, "a", 1, tc.recovery)
		require.Equal(t, codes.ResourceExhausted, status.Code(err))
	}
	for _, op := range []db.JobCommand{
		{Cancel: &db.CancelJob{}}, {Resolve: &db.ResolveJob{}}, {ResolveResource: &db.ResolveJobResource{}},
		{Purge: &db.PurgeJob{}}, {CompactReceipts: &db.CompactJobReceipts{}}, {CompactConfigurationReceipts: &db.CompactJobConfigurationReceipts{}},
		{Control: &db.ControlJob{Change: djob.JobControlChange{OperatorCancel: &djob.JobCancellation{}}}},
		{Control: &db.ControlJob{Change: djob.JobControlChange{Cancel: &djob.JobCancellation{}}}},
	} {
		require.True(t, op.RecoveryWork())
	}
	require.False(t, (&db.JobCommand{Control: &db.ControlJob{Change: djob.JobControlChange{
		Cancel: &djob.JobCancellation{}, Resume: true,
	}}}).RecoveryWork())
}

func TestJobIngressCountsChunkedJSONAndCredentialRotation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := DefaultJobIngressConfig()
		cfg.Subject.BytesPerSecond = maxAPIRequestBytes
		auth := genericCredentials()
		rotated := strings.Repeat("x", 40)
		auth.Credentials = append(auth.Credentials, APICredential{TenantID: "alpha", Subject: "alpha/reader", Role: APIReader, Token: rotated})
		svc, err := NewJobsServiceWithIngress(nil, *auth, cfg)
		require.NoError(t, err)
		httpAPI := svc.(*jobsServer).HTTPHandler()
		for i, token := range []string{genericToken("alpha/reader"), rotated} {
			padded := append([]byte(`{"kind":"RUN"}`), bytes.Repeat([]byte{' '}, maxAPIRequestBytes/2)...)
			r := httptest.NewRequest(http.MethodPost, "/api/jobs/v1/list", bytes.NewReader(padded))
			r.ContentLength = -1
			r.Header.Set("Authorization", "Bearer "+token)
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			httpAPI.ServeHTTP(w, r)
			if i == 0 {
				require.Equal(t, http.StatusServiceUnavailable, w.Code, "no backend in this fixture")
			} else {
				require.Equal(t, http.StatusTooManyRequests, w.Code)
			}
		}
	})
}

func TestJobIngressStatusAndConfiguration(t *testing.T) {
	for _, code := range []string{"quota_exceeded", "lifecycle_limit", "poll_too_soon"} {
		rec := httptest.NewRecorder()
		writeAPIError(rec, &db.CommandRejection{Code: code})
		require.Equal(t, http.StatusTooManyRequests, rec.Code)
		require.Empty(t, rec.Header().Get("Retry-After"), "durable receipts cannot be retried as transient ingress failures")
	}
	_, err := newJobIngress(JobIngressConfig{})
	require.NoError(t, err)
	cfg := DefaultJobIngressConfig()
	cfg.Tenant.BytesPerSecond = maxAPIRequestBytes - 1
	_, err = NewJobsServiceWithIngress(nil, *genericCredentials(), cfg)
	require.Error(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = (&jobsServer{}).admitJob(ctx, &apiCredential{}, "a", 0, false)
	require.Equal(t, codes.Canceled, status.Code(err))
}

func TestJobIngressChargesOriginalRPCPayload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := DefaultJobIngressConfig()
		cfg.Subject.BytesPerSecond = maxAPIRequestBytes
		g, err := newJobIngress(cfg)
		require.NoError(t, err)
		s := &jobsServer{ingress: g}
		p := &apiCredential{tenantID: "a", subject: "user", role: APIReader}
		hook := jobRPCStats{}
		ctx := hook.TagRPC(t.Context(), &stats.RPCTagInfo{FullMethodName: jp.Jobs_List_FullMethodName})
		hook.HandleRPC(ctx, &stats.InPayload{Length: maxAPIRequestBytes, CompressedLength: 150})
		done, err := s.admitJob(ctx, p, "a", 20, false)
		require.NoError(t, err)
		done()
		_, err = s.admitJob(t.Context(), p, "a", 1, false)
		require.Equal(t, codes.ResourceExhausted, status.Code(err))
	})
}
