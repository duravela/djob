package server

import (
	"context"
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

func TestJobLifecycleOperatorHTTPS(t *testing.T) {
	cfg := apiTestConfig(t.TempDir())
	cfg.APIAuth = genericCredentials()
	s := startAPI(t, cfg)
	c := genericClient(t, s)
	tenantAPI(t, c, "alpha")
	definitionAPI(t, c, "alpha", "hash", "sha256", "", nil)
	api := httptest.NewTLSServer(s.jobs.HTTPHandler())
	defer api.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	client := func(actor string) *conversation.Client {
		t.Helper()
		cl, err := conversation.NewClient(api.URL, "alpha", genericToken(actor), api.Client())
		require.NoError(t, err)
		return cl
	}
	check := func(code int, err error) {
		t.Helper()
		var e *conversation.APIError
		require.ErrorAs(t, err, &e)
		require.Equal(t, code, e.StatusCode, e.Message)
	}
	req := func(id string) conversation.Request { return conversation.Request{ID: id, At: time.Now()} }

	platform, tenant, writer, reader := client("ops/alice"), client("alpha/operator"), client("alpha/writer"), client("alpha/reader")
	settings, err := reader.LifecycleSettings(ctx)
	require.NoError(t, err)
	require.Equal(t, "alpha", settings.Usage.TenantID)
	require.Equal(t, "finite", settings.Policy.Class)
	require.Zero(t, settings.Policy.Revision)
	for _, actor := range []string{"alpha/producer", "alpha/callback", "beta/operator"} {
		_, err := client(actor).LifecycleSettings(ctx)
		check(403, err)
	}

	policy := settings.Policy
	policy.Class, policy.GrantDefinitionID, policy.MaxPaused = "renewable", "hash", 1
	set := req("set")
	for _, actor := range []string{"alpha/reader", "alpha/writer", "alpha/operator", "beta/operator"} {
		check(403, client(actor).SetLifecyclePolicy(ctx, set, 0, policy, "test ceiling"))
	}
	require.NoError(t, platform.SetLifecyclePolicy(ctx, set, 0, policy, "test ceiling"))
	require.NoError(t, platform.SetLifecyclePolicy(ctx, set, 0, policy, "test ceiling"))
	check(409, platform.SetLifecyclePolicy(ctx, set, 0, policy, "different reason"))
	check(409, platform.SetLifecyclePolicy(ctx, req("stale"), 0, policy, "stale policy"))
	_, err = reader.LifecycleAudit(ctx, set.ID)
	check(403, err)
	_, err = client("beta/operator").LifecycleAudit(ctx, set.ID)
	check(403, err)
	_, err = platform.LifecycleAudit(ctx, "stale")
	check(404, err)
	audit, err := tenant.LifecycleAudit(ctx, set.ID)
	require.NoError(t, err)
	require.Equal(t, "ops/alice", audit.Actor)
	require.Equal(t, "policy", audit.Operation)
	require.NotNil(t, audit.Policy)
	require.Equal(t, "hash", audit.Policy.GrantDefinitionID)
	require.Equal(t, "test ceiling", audit.Reason)
	require.EqualValues(t, 1, audit.Revision)

	spec := djob.ControlledLaunch{DefinitionID: "hash", DefinitionRevision: 1, Paused: true}
	launch := req("launch")
	launch.At = launch.At.Add(-7 * 24 * time.Hour)
	before := time.Now()
	h, err := writer.LaunchControlled(ctx, launch, "work", spec)
	require.NoError(t, err)
	_, err = writer.LaunchControlled(ctx, req("extra"), "extra", spec)
	check(429, err)
	admin, err := tenant.Attach(ctx, "work")
	require.NoError(t, err)
	view, err := admin.Lifecycle(ctx)
	require.NoError(t, err)
	require.False(t, view.Legacy)
	require.NotNil(t, view.Lifecycle)
	l := view.Lifecycle
	require.Equal(t, "renewable", l.Policy.Class)
	require.EqualValues(t, 1, l.Policy.Revision)
	require.False(t, l.StartedAt.Before(before), "a caller-supplied timestamp cannot backdate the lifecycle")
	require.Equal(t, djob.JobPaused, view.Status)
	settings, err = reader.LifecycleSettings(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, settings.Usage.Paused)
	require.EqualValues(t, 1, settings.Usage.Pending)

	// A controller has no power to extend, revoke or adopt its own run.
	check(403, h.AdoptLifecycle(ctx, req("adopt"), "writer"))
	check(403, admin.AdoptLifecycle(ctx, req("adopt"), "tenant"))
	check(403, h.RenewLifecycle(ctx, req("writer-renew"), l.Revision, time.Nanosecond, "writer"))
	check(403, h.RevokeLifecycle(ctx, req("writer-revoke"), l.Revision, "writer"))
	renew := req("renew")
	require.NoError(t, admin.RenewLifecycle(ctx, renew, l.Revision, time.Nanosecond, "approved extension"))
	require.NoError(t, admin.RenewLifecycle(ctx, renew, l.Revision, time.Nanosecond, "approved extension"))
	check(409, admin.RenewLifecycle(ctx, renew, l.Revision, time.Nanosecond, "changed reason"))
	check(409, admin.RevokeLifecycle(ctx, req("stale-revoke"), l.Revision, "superseded"))
	current, err := h.Lifecycle(ctx)
	require.NoError(t, err)
	require.Equal(t, l.Revision+1, current.Lifecycle.Revision)
	require.True(t, current.Lifecycle.ExpiresAt.After(l.ExpiresAt))
	require.Equal(t, l.PausedAt, current.Lifecycle.PausedAt)
	require.Equal(t, l.LastProgress, current.Lifecycle.LastProgress)
	require.Equal(t, l.Deadline, current.Lifecycle.Deadline)
	audit, err = platform.LifecycleAudit(ctx, renew.ID)
	require.NoError(t, err)
	require.Equal(t, "alpha/operator", audit.Actor)
	require.Equal(t, "extend", audit.Operation)
	require.Equal(t, h.ID(), audit.RunID)
	require.Equal(t, current.Lifecycle.Revision, audit.Revision)
	require.Equal(t, current.Lifecycle.ExpiresAt, audit.ExpiresAt)

	// Revocation has its own admission lane when ordinary calls are saturated.
	ordinary := s.jobs.ingress.ordinary
	p := &apiCredential{tenantID: "alpha", subject: "alpha/operator", role: APIOperator}
	var active []func()
	for range DefaultJobIngressConfig().Subject.Concurrent {
		release := ordinary.acquire(p, "alpha", 1)
		require.NotNil(t, release)
		active = append(active, release)
	}
	_, err = admin.Lifecycle(ctx)
	check(429, err)
	revoke := req("revoke")
	require.NoError(t, admin.RevokeLifecycle(ctx, revoke, current.Lifecycle.Revision, "decommissioned"))
	for _, release := range active {
		release()
	}
	require.NoError(t, admin.RevokeLifecycle(ctx, revoke, current.Lifecycle.Revision, "decommissioned"))
	final, err := h.Lifecycle(ctx)
	require.NoError(t, err)
	require.True(t, final.Lifecycle.Stopped)
	require.Equal(t, djob.JobCancelled, final.Status)
	audit, err = tenant.LifecycleAudit(ctx, revoke.ID)
	require.NoError(t, err)
	require.Equal(t, "revoke", audit.Operation)
	require.Equal(t, final.Lifecycle.Revision, audit.Revision)
	require.Equal(t, final.Status, audit.Status)
	settings, err = reader.LifecycleSettings(ctx)
	require.NoError(t, err)
	require.Zero(t, settings.Usage.Paused)
	require.Zero(t, settings.Usage.Pending)
	_, err = writer.LaunchControlled(ctx, req("replacement"), "replacement", spec)
	require.NoError(t, err)
}

func TestJobLifecycleStrictRequests(t *testing.T) {
	s, err := NewJobsService(nil, *genericCredentials())
	require.NoError(t, err)
	api := s.(*jobsServer).HTTPHandler()
	for _, tc := range []struct {
		path, body string
		code       int
	}{
		{"", `{"tenant_id":"alpha","tenant_id":"beta"}`, 400},
		{"", `{"tenant_id":"alpha","RUN_ID":"work"}`, 400},
		{"", `{"run_id":null}`, 400},
		{"", `{"tenant_id":"alpha","run_id":""}`, 400},
		{"", `{"tenant_id":"alpha","change":{"revoke":true}}`, 400},
		{"", `{"tenant_id":"alpha"}{}`, 400},
		{"?foo=1", `{"tenant_id":"alpha"}`, 400},
		{"/audit", `{"tenant_id":"alpha","request_id":"revoke","run_id":"work"}`, 400},
		{"/audit", `{"tenant_id":"alpha","request_id":""}`, 400},
		{"/change", `{"tenant_id":"alpha","actor":"ops/alice","change":{"revoke":true}}`, 400},
		{"/change", `{"tenant_id":"alpha","change":{"revoke":true,"revoke":false}}`, 400},
		{"/change", `{"tenant_id":"alpha","change":{"expected_revision":1}}`, 400},
		{"/change", `{"tenant_id":"alpha","change":{"policy":{"max_lifetime_ns":3600000,"max_lifetime_ns":5000000}}}`, 400},
		{"/change", `{"tenant_id":"alpha","change":{"adopt":true,"reason":"a","extend_ns":1},"run_id":"work","command":{}}`, 400},
		{"/change", `{"tenant_id":"alpha","change":{"revoke":true,"reason":"a","extend_ns":1},"run_id":"work","command":{}}`, 400},
		{"/change", `{"tenant_id":"alpha","change":{"revoke":true,"reason":"a"},"command":{}}`, 400},
		{"/change", `{"tenant_id":"alpha","change":{"policy":{},"reason":"a"},"run_id":"work","command":{}}`, 400},
		{"/change", `{"tenant_id":"alpha","change":{"policy":{"tenant_id":"beta"},"reason":"a"},"command":{}}`, 400},
		{"", strings.Repeat("x", maxAPIRequestBytes+1), 429},
	} {
		r := httptest.NewRequest(http.MethodPost, "/api/jobs/v1/lifecycle"+tc.path, strings.NewReader(tc.body))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Authorization", "Bearer "+genericToken("ops/alice"))
		rec := httptest.NewRecorder()
		api.ServeHTTP(rec, r)
		require.Equal(t, tc.code, rec.Code, rec.Body.String())
		require.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
	}
}

type wrongScopeLifecycleBackend struct{ JobsBackend }

func (wrongScopeLifecycleBackend) GetJobLifecyclePolicy(tenant string) (*djob.JobLifecyclePolicy, error) {
	return &djob.JobLifecyclePolicy{TenantID: tenant}, nil
}

func (wrongScopeLifecycleBackend) GetJobLifecycleUsage(string) (*djob.JobLifecycleUsage, error) {
	return &djob.JobLifecycleUsage{TenantID: "beta"}, nil
}

func (wrongScopeLifecycleBackend) GetJobRecord(q db.JobRecordQuery) (db.JobRecord, error) {
	return db.JobRecord{Run: &db.JobRun{TenantID: q.TenantID, ID: q.ID, Lifecycle: &djob.JobLifecycle{Policy: djob.JobLifecyclePolicy{TenantID: "beta"}}}}, nil
}

func TestJobLifecycleReadValidatesScope(t *testing.T) {
	s, err := NewJobsService(wrongScopeLifecycleBackend{}, *genericCredentials())
	require.NoError(t, err)
	for _, body := range []string{`{}`, `{"run_id":"work"}`} {
		r := httptest.NewRequest(http.MethodPost, "/api/jobs/v1/lifecycle", strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Authorization", "Bearer "+genericToken("alpha/reader"))
		rec := httptest.NewRecorder()
		s.(*jobsServer).HTTPHandler().ServeHTTP(rec, r)
		require.Equal(t, 500, rec.Code)
		require.NotContains(t, rec.Body.String(), "beta")
	}
}

func TestJobLifecycleControllerExpiresUnownedPause(t *testing.T) {
	cfg := apiTestConfig(t.TempDir())
	cfg.APIAuth = genericCredentials()
	cfg.JobMaintenance.PollInterval = 10 * time.Millisecond
	cfg.StateMonitor.SampleInterval = MinStateSampleInterval
	s := startAPI(t, cfg)
	c := genericClient(t, s)
	tenantAPI(t, c, "alpha")
	definitionAPI(t, c, "alpha", "hash", "sha256", "", nil)
	api := httptest.NewTLSServer(s.jobs.HTTPHandler())
	defer api.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	platform, err := conversation.NewClient(api.URL, "alpha", genericToken("ops/alice"), api.Client())
	require.NoError(t, err)
	writer, err := conversation.NewClient(api.URL, "alpha", genericToken("alpha/writer"), api.Client())
	require.NoError(t, err)
	policy := djob.DefaultJobLifecyclePolicy()
	policy.MaxPauseTime = 200 * time.Millisecond
	req := func(id string) conversation.Request { return conversation.Request{ID: id, At: time.Now()} }
	require.NoError(t, platform.SetLifecyclePolicy(ctx, req("bounded"), 0, policy, "short pause"))
	launch := req("create")
	spec := djob.ControlledLaunch{DefinitionID: "hash", DefinitionRevision: 1, Paused: true}
	h, err := writer.LaunchControlled(ctx, launch, "work", spec)
	require.NoError(t, err)
	// New policy must not reset the already committed pause window.
	require.NoError(t, platform.SetLifecyclePolicy(ctx, req("restore"), 1, djob.DefaultJobLifecyclePolicy(), "restore defaults"))
	run, err := h.Await(ctx)
	require.NoError(t, err)
	require.Equal(t, djob.JobCancelled, run.Status)
	require.Zero(t, run.AttemptCount)
	require.Zero(t, run.ActionCount)
	// Redelivery returns the original acknowledgement but cannot revive work.
	_, err = writer.LaunchControlled(ctx, launch, "work", spec)
	require.NoError(t, err)
	view, err := h.Lifecycle(ctx)
	require.NoError(t, err)
	require.Equal(t, djob.JobCancelled, view.Status)
	require.True(t, view.Lifecycle.Stopped)
	require.EqualValues(t, 1, view.Lifecycle.Policy.Revision)
	require.Equal(t, "pause", view.Lifecycle.ExpiryCause)
	require.Eventually(t, func() bool {
		families := scrapeMetrics(t, s)
		const metric = "djob_job_lifecycle_expired_total"
		return families[metric] != nil && metricValue(t, families, metric, "cause", "pause") == 1
	}, 5*time.Second, 50*time.Millisecond)
	require.Equal(t, policy.MaxPauseTime, view.Lifecycle.Deadline.Sub(view.Lifecycle.PausedAt))
	require.False(t, time.Now().Before(view.Lifecycle.Deadline))
	settings, err := writer.LifecycleSettings(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 2, settings.Policy.Revision)
	require.Zero(t, settings.Usage.Pending)
	require.Zero(t, settings.Usage.Paused)
}
