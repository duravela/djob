package console

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/consolesession"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const diagnosticPage = `{"tenant_id":"alpha","observed_at":"2026-03-16T00:00:00Z","applied_index":"9007199254740993",
	"policy":{"tenant_id":"alpha"},"usage":{"tenant_id":"alpha"},"runs":[{"tenant_id":"alpha","run_id":"export",
	"legacy":false,"lifecycle":{"policy":{"tenant_id":"alpha"},"revision":"42"},"gates":["resource_busy"],
	"resources":[{"id":"bus","state":"owned"}]}]}`

const lifecycleExtension = `{"tenant_id":"alpha","run_id":"export","change":{"expected_revision":"9007199254740993","reason":"wait for export","extend_ns":9007200000000000}}`
const lifecycleRevocation = `{"tenant_id":"alpha","run_id":"export","change":{"expected_revision":"42","reason":"provider retired","revoke":true}}`
const lifecycleAdoption = `{"tenant_id":"alpha","run_id":"export","change":{"expected_revision":"0","reason":"apply lifecycle","adopt":true}}`

func TestConsoleDiagnosticsBoundedReadAndFailover(t *testing.T) {
	var first, second atomic.Int32
	fallback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		second.Add(1)
		assert.Equal(t, "Bearer "+testToken, r.Header.Get("Authorization"))
		assert.Equal(t, "/api/jobs/v1/diagnostics", r.URL.Path)
		assert.Equal(t, "POST", r.Method)
		var q diagnosticsQuery
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&q))
		assert.Equal(t, "alpha", q.TenantID)
		if q.RunID == nil {
			assert.Equal(t, 1, *q.PageSize)
			assert.Equal(t, "last", *q.PageToken)
			writeJSON(w, 200, json.RawMessage(strings.TrimSuffix(diagnosticPage, "}")+`,"next_page_token":"next"}`))
			return
		}
		assert.Equal(t, "export", *q.RunID)
		writeJSON(w, 200, json.RawMessage(diagnosticPage))
	}))
	defer fallback.Close()
	reader := Identity{TenantID: "alpha", Role: "reader", Subject: "inspector"}
	b := newBrowserAs(t, reader, func(w http.ResponseWriter, r *http.Request) {
		first.Add(1)
		problem(w, 503, "not ready")
	}, func(c *Config) { c.Controllers = append(c.Controllers, fallback.URL) })
	for _, input := range []string{
		`{}`, `{"tenant_id":"alpha","page_size":0}`, `{"tenant_id":"alpha","page_size":17}`,
		`{"tenant_id":"alpha","page_token":""}`, `{"tenant_id":"alpha","run_id":null}`,
		`{"tenant_id":"alpha","run_id":"export","page_size":1}`, `{"tenant_id":"alpha","run_id":"export","page_token":"last"}`,
		`{"tenant_id":"alpha","platform":true}`, `{"tenant_id":"alpha","page_token":"` + strings.Repeat("x", 4097) + `"}`,
	} {
		require.Equal(t, 400, b.call("POST", "diagnostics", json.RawMessage(input)).Code)
	}
	require.Equal(t, 403, b.call("POST", "diagnostics", map[string]string{"tenant_id": "beta"}).Code)
	require.Equal(t, 403, b.call("POST", "diagnostics", map[string]string{"tenant_id": "alpha"}, func(r *http.Request) { r.Header.Del("X-Djob-CSRF") }).Code)
	require.Zero(t, first.Load())
	w := b.call("POST", "diagnostics", map[string]any{"tenant_id": "alpha", "page_token": "last", "page_size": 1})
	require.Equal(t, 200, w.Code, w.Body.String())
	require.Equal(t, fallback.URL, w.Header().Get("X-Djob-Controller"))
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	require.Contains(t, w.Body.String(), `"next_page_token":"next"`)
	require.Contains(t, w.Body.String(), `"applied_index":"9007199254740993"`)
	detail := b.call("POST", "diagnostics", map[string]string{"tenant_id": "alpha", "run_id": "export"})
	require.Equal(t, 200, detail.Code, detail.Body.String())
	require.JSONEq(t, diagnosticPage, detail.Body.String())
	require.EqualValues(t, 1, first.Load())
	require.EqualValues(t, 2, second.Load())
}

func TestConsoleDiagnosticsRejectMismatchedSnapshot(t *testing.T) {
	id := "export"
	detail := diagnosticsQuery{TenantID: "alpha", RunID: &id}
	replace := func(from, to string) []byte { return []byte(strings.Replace(diagnosticPage, from, to, 1)) }
	for _, data := range [][]byte{
		replace(`"tenant_id":"alpha"`, `"tenant_id":"beta"`),
		replace(`"policy":{"tenant_id":"alpha"}`, `"policy":{"tenant_id":"beta"}`),
		replace(`"usage":{"tenant_id":"alpha"}`, `"usage":{"tenant_id":"beta"}`),
		replace(`"runs":[{"tenant_id":"alpha"`, `"runs":[{"tenant_id":"beta"`),
		replace(`"lifecycle":{"policy":{"tenant_id":"alpha"}`, `"lifecycle":{"policy":{"tenant_id":"beta"}`),
		replace(`"revision":"42"`, `"revision":"42","reason":"operator audit"`),
		replace(`"legacy":false`, `"legacy":true`),
		replace(`"run_id":"export"`, `"run_id":"other"`),
		replace(`"run_id":"export"`, `"run_id":"other","run_id":"export"`),
		replace(`"run_id":"export"`, `"RUN_ID":"other","run_id":"export"`),
		replace(`"state":"owned"`, `"state":"owned","owner_run_id":"other"`),
		replace(`"state":"owned"`, `"state":"owned","owner_tenant_id":"alpha","owner_run_id":"other"`),
		replace(`"runs":[`, `"next_page_token":"next","runs":[`),
	} {
		require.False(t, detail.matches(data, false), string(data))
	}
	owners := replace(`"state":"owned"`, `"state":"owned","owner_tenant_id":"beta","owner_run_id":"private-owner"`)
	require.True(t, detail.matches(owners, true))
	b := newBrowser(t, func(w http.ResponseWriter, r *http.Request) { writeJSON(w, 200, json.RawMessage(owners)) })
	w := b.call("POST", "diagnostics", detail)
	require.Equal(t, 502, w.Code)
	require.NotContains(t, w.Body.String(), "private-owner")
	empty := []byte(`{"tenant_id":"alpha","applied_index":"5","observed_at":"2026-03-16T00:00:00Z","policy":{"tenant_id":"alpha"},"usage":{"tenant_id":"alpha"},"runs":[]}`)
	require.False(t, detail.matches(empty, false))
	token := "next"
	page := diagnosticsQuery{TenantID: "alpha", PageToken: &token}
	require.True(t, page.matches(empty, false))
	require.False(t, page.matches(replace(`"runs":[`, `"next_page_token":"next","runs":[`), false))
}

func TestConsoleLifecycleRequiresScopedReview(t *testing.T) {
	noRequest := func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected upstream request %s", r.URL)
		problem(w, 500, "unexpected upstream request")
	}
	for _, role := range []string{"reader", "writer"} {
		b := newBrowserAs(t, Identity{Subject: "inspector", TenantID: "alpha", Role: role}, noRequest)
		require.Equal(t, 403, b.call("POST", "mutations/lifecycle", json.RawMessage(lifecycleExtension)).Code)
		require.Equal(t, 403, b.call("POST", "lifecycle/audit", lifecycleAuditQuery{TenantID: "alpha", RequestID: "id"}).Code)
	}
	b := newBrowserAs(t, Identity{TenantID: "alpha", Role: "operator", Subject: "operator"}, noRequest)
	require.Equal(t, 403, b.call("POST", "mutations/lifecycle", json.RawMessage(lifecycleAdoption)).Code)
	require.Equal(t, 403, b.call("POST", "mutations/lifecycle", json.RawMessage(strings.Replace(lifecycleRevocation, "alpha", "beta", 1))).Code)
	require.Equal(t, 403, b.call("POST", "lifecycle/audit", lifecycleAuditQuery{TenantID: "beta", RequestID: "id"}).Code)
	require.Equal(t, 400, b.call("POST", "lifecycle/audit", lifecycleAuditQuery{TenantID: "alpha", RequestID: strings.Repeat("x", 241)}).Code)
	require.Equal(t, 403, b.call("POST", "mutations/lifecycle", json.RawMessage(lifecycleRevocation), func(r *http.Request) { r.Header.Del("X-Djob-CSRF") }).Code)
	require.Equal(t, 400, b.call("POST", "mutations/lifecycle?tenant=beta", json.RawMessage(lifecycleRevocation)).Code)
	for _, change := range []string{
		`"revoke":true`, `"expected_revision":"1"`, `"expected_revision":1,"revoke":true`, `"expected_revision":"01","revoke":true`,
		`"expected_revision":"1","revoke":null`, `"Expected_revision":"1","revoke":true`, `"expected_revision":"1","revoke":true,"revoke":true`,
		`"expected_revision":"1","extend_ns":1,"adopt":false`, `"expected_revision":"0","adopt":false`,
		`"expected_revision":"0","extend_ns":1`, `"expected_revision":"1","extend_ns":0`, `"expected_revision":"1","extend_ns":-1`,
		`"expected_revision":"1","extend_ns":9007199254740993`,
		`"expected_revision":"1","extend_ns":1.5`, `"expected_revision":"1","extend_ns":9223372036854775808`,
		`"expected_revision":"1","revoke":true,"extend_ns":1`, `"expected_revision":"1","adopt":true`,
		`"expected_revision":"0","revoke":true`, `"expected_revision":"18446744073709551615","revoke":true`,
		`"expected_revision":"0","policy":{}`,
	} {
		body := json.RawMessage(`{"tenant_id":"alpha","run_id":"r","change":{"reason":"record",` + change + `}}`)
		require.Equal(t, 400, b.call("POST", "mutations/lifecycle", body).Code, change)
	}
	for _, invalid := range []string{
		strings.Replace(lifecycleRevocation, "provider retired", "  ", 1),
		strings.Replace(lifecycleRevocation, "provider retired", strings.Repeat("õ", 2049), 1),
		strings.Replace(lifecycleRevocation, `"tenant_id"`, `"command":{"request_id":"caller-selected"},"tenant_id"`, 1),
		strings.Replace(lifecycleRevocation, `"change"`, `"actor":"caller-selected","change"`, 1),
	} {
		require.Equal(t, 400, b.call("POST", "mutations/lifecycle", json.RawMessage(invalid)).Code)
	}
	platform := newBrowserAs(t, Identity{Role: "operator", Subject: "platform"}, noRequest)
	for _, valid := range []string{lifecycleAdoption, lifecycleExtension, lifecycleRevocation} {
		result := platform.call("POST", "mutations/lifecycle", json.RawMessage(valid))
		require.Equal(t, 200, result.Code, result.Body.String())
		var pending pendingMutation
		require.NoError(t, json.Unmarshal(result.Body.Bytes(), &pending))
		require.Equal(t, "prepared", pending.State)
		require.NotZero(t, pending.DraftRevision)
		require.Equal(t, 409, platform.call("POST", "mutations/lifecycle", json.RawMessage(valid)).Code)
		require.Equal(t, 200, platform.call("DELETE", "mutations/current", map[string]string{"request_id": pending.RequestID}).Code)
	}
}

func TestConsoleLifecycleAcknowledgementAndRetry(t *testing.T) {
	var calls atomic.Int32
	var first []byte
	b := newBrowserAs(t, Identity{TenantID: "alpha", Role: "operator", Subject: "operator"}, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/api/jobs/v1/lifecycle/change", r.URL.Path)
		data, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		n := calls.Add(1)
		if n == 1 {
			first = data
		} else {
			assert.Equal(t, first, data)
		}
		var q lifecycleMutation
		assert.NoError(t, json.Unmarshal(data, &q))
		ack := map[string]string{"request_id": q.Command.ID, "tenant_id": q.TenantID, "run_id": q.RunID}
		switch n {
		case 1:
			ack["tenant_id"] = "sensitive-other-tenant"
		case 2:
			ack["run_id"] = "other"
		case 3:
			ack["request_id"] = "different"
		case 4:
			problem(w, 409, "no longer current")
			return
		case 5:
			ack["status"] = "extra"
		case 6:
			fmt.Fprintf(w, `{"request_id":%q,"tenant_id":"beta","tenant_id":"alpha","run_id":"export"}`, q.Command.ID)
			return
		}
		writeJSON(w, 200, ack)
	})
	w := b.call("POST", "mutations/lifecycle", json.RawMessage(lifecycleExtension))
	require.Equal(t, 200, w.Code, w.Body.String())
	var p pendingMutation
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &p))
	require.Zero(t, calls.Load())
	require.Contains(t, string(p.Request), `"extend_ns":9007200000000000`)
	var request lifecycleMutation
	require.NoError(t, json.Unmarshal(p.Request, &request))
	require.Equal(t, p.RequestID, request.Command.ID)
	require.NotZero(t, request.Command.At)
	require.Equal(t, "9007199254740993", request.Change.Revision)
	for range 6 {
		result := b.commit(p.RequestID)
		require.Equal(t, "uncertain", result.State)
		require.NotContains(t, string(result.Response), "sensitive-other-tenant")
		require.Equal(t, 409, b.call("DELETE", "mutations/current", map[string]string{"request_id": p.RequestID}).Code)
	}
	require.Equal(t, "confirmed", b.commit(p.RequestID).State)
	require.Equal(t, "confirmed", b.commit(p.RequestID).State)
	require.EqualValues(t, 7, calls.Load())
}

func TestConsoleLifecycleAuditChecksOperationAndIdentity(t *testing.T) {
	const audit = `{"tenant_id":"alpha","request_id":"renewal","run_id":"export","actor":"operator","at":"2026-03-16T00:00:00Z","operation":"extend","reason":"provider still active","revision":"7","expires_at":"2026-03-16T01:00:00Z","status":"waiting"}`
	const policy = `{"tenant_id":"alpha","request_id":"renewal","actor":"operator","at":"2026-03-16T00:00:00Z","operation":"policy","reason":"policy revision","revision":"7","policy":{"tenant_id":"alpha","revision":"7"}}`
	q := lifecycleAuditQuery{TenantID: "alpha", RequestID: "renewal"}
	for _, op := range []string{"adopt", "extend", "revoke"} {
		require.True(t, q.matches([]byte(strings.Replace(audit, "extend", op, 1))))
	}
	require.True(t, q.matches([]byte(policy)))
	for _, invalid := range []string{
		strings.Replace(audit, "alpha", "beta", 1),
		strings.Replace(audit, "operator", "", 1),
		strings.Replace(audit, "renewal", "other", 1),
		strings.Replace(audit, "export", "", 1),
		strings.Replace(audit, "extend", "policy", 1),
		strings.Replace(audit, "extend", "unknown", 1),
		strings.Replace(policy, `"policy":{"tenant_id":"alpha"`, `"policy":{"tenant_id":"beta"`, 1),
		strings.Replace(policy, `"revision":"7"`, `"revision":"8"`, 1),
	} {
		require.False(t, q.matches([]byte(invalid)), invalid)
	}
	b := newBrowserAs(t, Identity{Role: "operator", Subject: "ops"}, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/api/jobs/v1/lifecycle/audit", r.URL.Path)
		writeJSON(w, 200, json.RawMessage(audit))
	})
	result := b.call("POST", "lifecycle/audit", q)
	require.Equal(t, 200, result.Code)
	require.JSONEq(t, audit, result.Body.String())
	q.RequestID = "other"
	result = b.call("POST", "lifecycle/audit", q)
	require.Equal(t, 502, result.Code)
	require.NotContains(t, result.Body.String(), "provider still active")
}

// Two independently initialized consoles share only the encrypted review.
// The first loses the acknowledgement, the second must use the exact bytes
// and endpoint from that review even after restarting the browser session.
func TestConsoleLifecycleSharedReviewResumesExactRequest(t *testing.T) {
	token, err := consolesession.NewCredential()
	require.NoError(t, err)
	id, _, err := consolesession.ParseCredential(token)
	require.NoError(t, err)
	initial, err := json.Marshal(sharedReview{CSRF: sharedCSRF(token)})
	require.NoError(t, err)
	sealed, err := consolesession.SealReview(token, 7, 1, initial)
	require.NoError(t, err)
	record := &consolesession.Record{
		Binding: consolesession.Binding{ID: id, ClusterID: 7, Subject: "operator", Role: "operator", TenantID: "alpha"},
		Version: 1, CreatedAt: time.Now().UTC(), ExpiresAt: time.Now().Add(time.Hour), Ciphertext: sealed,
	}
	var mu sync.Mutex
	var first []byte
	var calls atomic.Int32
	controller := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "Bearer "+token, r.Header.Get("Authorization"))
		mu.Lock()
		defer mu.Unlock()
		switch r.URL.Path {
		case "/api/jobs/v1/console-sessions/read":
			writeJSON(w, 200, record)
		case "/api/jobs/v1/console-sessions/replace":
			var q struct {
				ExpectedVersion uint64
				Mutation        [32]byte
				Ciphertext      []byte
			}
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&q))
			assert.NotContains(t, string(q.Ciphertext), "provider retired")
			next, err := consolesession.Replace(record, q.ExpectedVersion, q.Mutation, q.Ciphertext, time.Now(), consolesession.Limits{MaxCiphertextBytes: consolesession.MaxReviewBytes, MaxLifetime: time.Hour})
			if !assert.NoError(t, err) {
				problem(w, 409, "version conflict")
				return
			}
			record = next
			writeJSON(w, 200, map[string]any{"Record": record})
		case "/api/jobs/v1/lifecycle/change":
			data, err := io.ReadAll(r.Body)
			assert.NoError(t, err)
			plaintext, err := consolesession.OpenReview(token, 7, record.Version, record.Ciphertext)
			assert.NoError(t, err)
			var stored sharedReview
			assert.NoError(t, json.Unmarshal(plaintext, &stored))
			if !assert.NotNil(t, stored.Pending) {
				problem(w, 500, "missing review")
				return
			}
			assert.Equal(t, "submitting", stored.Pending.State)
			assert.Equal(t, "lifecycle/change", stored.Pending.Endpoint)
			assert.Equal(t, data, stored.Pending.Request)
			if calls.Add(1) == 1 {
				first = data
				problem(w, 503, "commit response unavailable")
				return
			}
			assert.Equal(t, first, data)
			writeJSON(w, 200, map[string]string{"tenant_id": "alpha", "run_id": "export", "request_id": stored.Pending.RequestID})
		default:
			t.Errorf("unexpected shared request %s", r.URL)
			problem(w, 404, "unknown route")
		}
	}))
	defer controller.Close()
	reconnect := func() *browser {
		server, err := New(Config{Origin: testOrigin, SharedSessions: true, Controllers: []string{controller.URL}})
		require.NoError(t, err)
		t.Cleanup(server.Close)
		return &browser{t: t, server: server, cookie: &http.Cookie{Name: server.cookieName, Value: token}, csrf: sharedCSRF(token)}
	}
	a := reconnect()
	w := a.call("POST", "mutations/lifecycle", json.RawMessage(lifecycleRevocation))
	require.Equal(t, 200, w.Code, w.Body.String())
	var p pendingMutation
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &p))
	require.Equal(t, "uncertain", a.commit(p.RequestID).State)
	a.server.Close()
	b := reconnect()
	loaded := b.call("GET", "session", nil)
	require.Equal(t, 200, loaded.Code)
	require.Contains(t, loaded.Body.String(), p.RequestID)
	require.Contains(t, loaded.Body.String(), "uncertain")
	require.Equal(t, 409, b.call("POST", "mutations/lifecycle", json.RawMessage(lifecycleExtension)).Code)
	require.Equal(t, "confirmed", b.commit(p.RequestID).State)
	require.Equal(t, "confirmed", reconnect().commit(p.RequestID).State)
	require.EqualValues(t, 2, calls.Load())
}
