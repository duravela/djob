package server

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/db"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/duravela/djob/sdk/go/conversation"
	"github.com/stretchr/testify/require"
)

const diagnosticsPath = "/api/jobs/v1/diagnostics"

func queryDiagnostics(t *testing.T, h http.Handler, actor, body string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, diagnosticsPath, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	if actor != "" {
		r.Header.Set("Authorization", "Bearer "+genericToken(actor))
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.Equal(t, "Authorization", w.Header().Get("Vary"))
	return w
}

func TestJobDiagnosticsStrictQueries(t *testing.T) {
	s, err := NewJobsService(nil, *genericCredentials())
	require.NoError(t, err)
	h := s.(*jobsServer).HTTPHandler()
	for _, body := range []string{
		`{}`, `{"tenant_id":""}`, `{"tenant_id":"alpha","tenant_id":"beta"}`,
		`{"tenant_id":"alpha","run_id":null}`, `{"tenant_id":"alpha","run_id":""}`,
		`{"tenant_id":"alpha","RUN_ID":"r"}`, `{"tenant_id":"alpha","run_id":"r","page_size":1}`,
		`{"tenant_id":"alpha","run_id":"r","page_token":""}`,
		`{"tenant_id":"alpha","page_size":0}`, `{"tenant_id":"alpha","page_size":-1}`,
		`{"tenant_id":"alpha","page_size":17}`, `{"tenant_id":"alpha","page_size":2.5}`,
		`{"tenant_id":"alpha","page_size":"2"}`, `{"tenant_id":"alpha","page_token":""}`,
		`{"tenant_id":"alpha","page_token":null}`, `{"tenant_id":"alpha","page_token":"wrong"}`,
		`{"tenant_id":"alpha","page_token":"` + strings.Repeat("x", 4097) + `"}`,
		`{"tenant_id":"alpha","platform":true}`, `{"tenant_id":"alpha","now":0}`,
		`{"tenant_id":"alpha","command":{}}`, `{"tenant_id":"alpha"}{}`,
	} {
		w := queryDiagnostics(t, h, "alpha/reader", body)
		require.Equal(t, 400, w.Code, body)
	}
	for _, spec := range [][2]string{{diagnosticsPath + "?page_size=2", "application/json"}, {diagnosticsPath, "text/plain"}} {
		r := httptest.NewRequest(http.MethodPost, spec[0], strings.NewReader(`{"tenant_id":"alpha"}`))
		r.Header.Set("Content-Type", spec[1])
		r.Header.Set("Authorization", "Bearer "+genericToken("alpha/reader"))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		require.Equal(t, 400, w.Code)
	}
	require.Equal(t, 429, queryDiagnostics(t, h, "alpha/reader", strings.Repeat("x", maxAPIRequestBytes+1)).Code)
	const body = `{"tenant_id":"alpha"}`
	require.Equal(t, 401, queryDiagnostics(t, h, "", body).Code)
	for _, actor := range []string{"reader", "writer", "beta/operator", "alpha/callback", "alpha/producer"} {
		require.Equal(t, 403, queryDiagnostics(t, h, actor, body).Code, actor)
	}
	require.Equal(t, 503, queryDiagnostics(t, h, "alpha/reader", body).Code)
}

// No other JobsBackend call is implemented. An attempted mutation or
// separately loaded tenant query would panic instead of yielding diagnostics.
type diagnosticsBackend struct {
	JobsBackend
	calls    int
	platform bool
	limit    int
	edit     func(*db.JobDiagnosticsPage)
	err      error
}

func (b *diagnosticsBackend) JobDiagnostics(tenant, runID string, after []byte, limit int, platform bool, now time.Time) (db.JobDiagnosticsPage, error) {
	b.calls++
	b.platform, b.limit = platform, limit
	page := db.JobDiagnosticsPage{
		TenantID: tenant, ObservedAt: now, AppliedIndex: 1<<60 + 1,
		Policy: djob.JobLifecyclePolicy{TenantID: tenant}, Usage: djob.JobLifecycleUsage{TenantID: tenant},
		Runs: []db.JobDiagnostic{{TenantID: tenant, RunID: "r", Legacy: true, Resources: []db.JobDiagnosticResource{{ID: "bus"}}}},
	}
	if b.edit != nil {
		b.edit(&page)
	}
	return page, b.err
}

func TestJobDiagnosticsChecksProjectionAndOrdinaryAdmission(t *testing.T) {
	b := &diagnosticsBackend{}
	cfg := DefaultJobIngressConfig()
	cfg.Tenant.Concurrent = 1
	s, err := NewJobsServiceWithIngress(b, *genericCredentials(), cfg)
	require.NoError(t, err)
	srv := s.(*jobsServer)
	h := srv.HTTPHandler()
	const body = `{"tenant_id":"alpha"}`
	const one = `{"tenant_id":"alpha","run_id":"r"}`
	release, err := srv.admitJob(t.Context(), &apiCredential{tenantID: "alpha", subject: "writer", role: APIWriter}, "alpha", 1, false)
	require.NoError(t, err)
	refused := queryDiagnostics(t, h, "alpha/operator", body)
	require.Equal(t, 429, refused.Code)
	require.Equal(t, "1", refused.Header().Get("Retry-After"))
	require.Zero(t, b.calls)
	release()
	for _, actor := range []string{"alpha/reader", "alpha/writer", "alpha/operator", "ops/alice"} {
		w := queryDiagnostics(t, h, actor, body)
		require.Equal(t, 200, w.Code, w.Body.String())
		require.Contains(t, w.Body.String(), `"applied_index":"1152921504606846977"`)
		require.Equal(t, actor == "ops/alice", b.platform)
		require.Equal(t, 16, b.limit)
	}
	for _, edit := range []func(*db.JobDiagnosticsPage){
		func(p *db.JobDiagnosticsPage) { p.TenantID = "private" },
		func(p *db.JobDiagnosticsPage) { p.Usage.TenantID = "private" },
		func(p *db.JobDiagnosticsPage) { p.Policy.TenantID = "private" },
		func(p *db.JobDiagnosticsPage) { p.Runs[0].TenantID = "private" },
		func(p *db.JobDiagnosticsPage) { p.Runs[0].RunID = "private" },
		func(p *db.JobDiagnosticsPage) {
			p.Runs[0].Legacy = false
			p.Runs[0].Lifecycle = &djob.JobLifecycle{Policy: djob.JobLifecyclePolicy{TenantID: "private"}}
		},
		func(p *db.JobDiagnosticsPage) {
			p.Runs[0].Legacy = false
			p.Runs[0].Lifecycle = &djob.JobLifecycle{Policy: p.Policy, Reason: "private"}
		},
		func(p *db.JobDiagnosticsPage) { p.Runs[0].Resources[0].OwnerTenantID = "private" },
		func(p *db.JobDiagnosticsPage) { p.Runs[0].Resources[0].OwnerRunID = "private" },
		func(p *db.JobDiagnosticsPage) { p.NextCursor = []byte("private") },
		func(p *db.JobDiagnosticsPage) { p.Runs = append(p.Runs, p.Runs[0]) },
		func(p *db.JobDiagnosticsPage) { p.Runs = nil },
		func(p *db.JobDiagnosticsPage) { p.AppliedIndex = 0 },
		func(p *db.JobDiagnosticsPage) { p.ObservedAt = time.Time{} },
	} {
		b.edit = edit
		w := queryDiagnostics(t, h, "alpha/operator", one)
		require.Equal(t, 500, w.Code, w.Body.String())
		require.NotContains(t, w.Body.String(), "private")
		require.Equal(t, 1, b.limit)
	}
	b.edit = func(p *db.JobDiagnosticsPage) {
		p.Runs[0].Resources[0].OwnerTenantID, p.Runs[0].Resources[0].OwnerRunID = "beta", "occupant"
	}
	for _, actor := range []string{"alpha/reader", "alpha/writer", "alpha/operator"} {
		w := queryDiagnostics(t, h, actor, one)
		require.Equal(t, 500, w.Code)
		require.NotContains(t, w.Body.String(), "occupant")
		require.NotContains(t, w.Body.String(), "beta")
	}
	platform := queryDiagnostics(t, h, "ops/alice", one)
	require.Equal(t, 200, platform.Code)
	require.Contains(t, platform.Body.String(), `"owner_run_id":"occupant"`)
	b.edit = func(p *db.JobDiagnosticsPage) { p.Runs[0].Handler = strings.Repeat("x", maxJobReplyBytes) }
	over := queryDiagnostics(t, h, "alpha/reader", one)
	require.Equal(t, 429, over.Code)
	require.Empty(t, over.Header().Get("Retry-After"))
	b.edit = func(p *db.JobDiagnosticsPage) { p.Runs = nil }
	w := queryDiagnostics(t, h, "alpha/reader", body)
	require.Equal(t, 200, w.Code)
	require.Contains(t, w.Body.String(), `"runs":[]`)
	b.err = fmt.Errorf("private backend detail")
	failed := queryDiagnostics(t, h, "alpha/reader", body)
	require.Equal(t, 500, failed.Code)
	require.NotContains(t, failed.Body.String(), "private")
}

func TestJobDiagnosticsControllerSnapshotAndPaging(t *testing.T) {
	cfg := apiTestConfig(t.TempDir())
	cfg.APIAuth = genericCredentials()
	cfg.Raft.SnapshotCount = 1000
	s := startAPI(t, cfg)
	c := genericClient(t, s)
	tenantAPI(t, c, "alpha")
	tenantAPI(t, c, "beta")
	private := []byte("private input")
	definitionAPI(t, c, "alpha", "hash", "sha256", "", private)
	api := httptest.NewTLSServer(s.jobs.HTTPHandler())
	defer api.Close()
	client, err := conversation.NewClient(api.URL, "alpha", genericToken("alpha/writer"), api.Client())
	require.NoError(t, err)
	for _, id := range []string{"a", "b", "c"} {
		_, err := client.LaunchControlled(t.Context(), conversation.Request{ID: "create-" + id, At: time.Now()}, id, djob.ControlledLaunch{DefinitionID: "hash", DefinitionRevision: 1, Paused: true})
		require.NoError(t, err)
	}
	applied := s.application.Store.LastAppliedIndex()
	paused := uint64(3)
	query := func(actor, body string, want int) diagnosticsResponse {
		t.Helper()
		r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+s.HTTPAddr()+diagnosticsPath, strings.NewReader(body))
		require.NoError(t, err)
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Authorization", "Bearer "+genericToken(actor))
		response, err := http.DefaultClient.Do(r)
		require.NoError(t, err)
		defer response.Body.Close()
		data, err := io.ReadAll(response.Body)
		require.NoError(t, err)
		require.Equal(t, want, response.StatusCode, string(data))
		require.NotContains(t, string(data), base64.StdEncoding.EncodeToString(private))
		require.NotContains(t, string(data), "private input")
		require.NotContains(t, string(data), "private stop evidence")
		var out diagnosticsResponse
		if want == 200 {
			require.NoError(t, json.Unmarshal(data, &out))
			require.Equal(t, applied, out.AppliedIndex)
			require.False(t, out.ObservedAt.IsZero())
			require.Equal(t, "alpha", out.TenantID)
			require.Equal(t, paused, out.Usage.Paused)
			require.Equal(t, "finite", out.Policy.Class)
			require.NotContains(t, string(data), "next_cursor")
		}
		return out
	}
	first := query("alpha/reader", `{"tenant_id":"alpha","page_size":1}`, 200)
	require.Len(t, first.Runs, 1)
	require.Equal(t, "a", first.Runs[0].RunID)
	require.NotEmpty(t, first.NextPageToken)
	next := func(tenant, token string) string {
		return fmt.Sprintf(`{"tenant_id":%q,"page_token":%q}`, tenant, token)
	}
	second := query("alpha/operator", next("alpha", first.NextPageToken), 200)
	require.Len(t, second.Runs, 2)
	require.Equal(t, "b", second.Runs[0].RunID)
	require.Equal(t, "c", second.Runs[1].RunID)
	require.Empty(t, second.NextPageToken)
	query("ops/alice", next("alpha", first.NextPageToken), 400)
	query("beta/reader", next("beta", first.NextPageToken), 400)
	query("alpha/reader", next("alpha", first.NextPageToken+"x"), 400)
	query("alpha/reader", next("alpha", first.NextPageToken+"\n"), 400)
	query("alpha/reader", next("alpha", jobPageToken(jobPageScope(1, "alpha", "", false), []byte("a"))), 400)
	query("alpha/reader", next("alpha", diagnosticsToken("alpha", false, []byte("bad key"))), 400)
	query("alpha/reader", `{"tenant_id":"alpha","run_id":"missing"}`, 404)
	one := query("alpha/reader", `{"tenant_id":"alpha","run_id":"c"}`, 200)
	require.Len(t, one.Runs, 1)
	run := one.Runs[0]
	require.Equal(t, "c", run.RunID)
	require.Nil(t, one.NextCursor)
	require.Empty(t, one.NextPageToken)
	require.Equal(t, "alpha/writer", run.Controller)
	require.Equal(t, db.JobPaused, run.Status)
	require.Contains(t, run.Gates, "paused")
	require.NotNil(t, run.Lifecycle)
	require.False(t, run.Legacy)
	require.Equal(t, applied, s.application.Store.LastAppliedIndex())

	// Act using the observed grant revision. A fresh read must show a
	// consistent stop and lower usage, without the operator's free text.
	operator, err := conversation.NewClient(api.URL, "alpha", genericToken("alpha/operator"), api.Client())
	require.NoError(t, err)
	job, err := operator.Attach(t.Context(), run.RunID)
	require.NoError(t, err)
	req := conversation.Request{ID: "stop-c", At: time.Now()}
	require.NoError(t, job.RevokeLifecycle(t.Context(), req, run.Lifecycle.Revision, "private stop evidence"))
	applied, paused = s.application.Store.LastAppliedIndex(), paused-1
	updated := query("alpha/reader", `{"tenant_id":"alpha","run_id":"c"}`, 200)
	require.Equal(t, db.JobCancelled, updated.Runs[0].Status)
	require.True(t, updated.Runs[0].Lifecycle.Stopped)
	require.Contains(t, updated.Runs[0].Gates, "terminal")
	audit, err := operator.LifecycleAudit(t.Context(), req.ID)
	require.NoError(t, err)
	require.Equal(t, "private stop evidence", audit.Reason)
	require.Equal(t, audit.Revision, updated.Runs[0].Lifecycle.Revision)
	require.Equal(t, applied, s.application.Store.LastAppliedIndex())
}
