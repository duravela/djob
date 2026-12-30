package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/duravela/djob/pkg/db"
	"github.com/duravela/djob/pkg/store"
	djob "github.com/duravela/djob/sdk/go"
	"github.com/duravela/djob/sdk/go/conversation"
	"github.com/stretchr/testify/require"
)

// No mutation or query fallback. Any accidental call to the embedded
// JobsBackend would panic, including a write just to service an idle wait.
type waitBackend struct {
	JobsBackend
	cluster, applied, revision   uint64
	row                          *db.JobObservation
	readErr, watchErr            error
	wake                         chan struct{}
	onRead                       func()
	registrations, reads, active int
}

func newWaitBackend() *waitBackend {
	row := &db.JobObservation{TenantID: "alpha", ID: "r", Status: db.JobWaiting}
	row.Definition.ID, row.Definition.Revision = "report", 1
	row.Definition.Handler, row.Definition.HandlerVersion = "operation", "1"
	return &waitBackend{cluster: 5, applied: 12, revision: 7, row: row}
}

func (b *waitBackend) JobObservationClusterID() uint64 { return b.cluster }
func (b *waitBackend) WatchJob(string, string) (<-chan struct{}, func(), error) {
	if b.watchErr != nil {
		return nil, nil, b.watchErr
	}
	b.registrations++
	b.active++
	b.wake = make(chan struct{})
	return b.wake, func() { b.active-- }, nil
}

func (b *waitBackend) ObserveJob(string, string) (*db.JobObservation, uint64, uint64, error) {
	b.reads++
	row, applied, revision := b.row, b.applied, b.revision
	if f := b.onRead; f != nil {
		b.onRead = nil
		f()
	}
	return row, applied, revision, b.readErr
}

func waitServer(t *testing.T, b JobsBackend) *jobsServer {
	t.Helper()
	srv, err := NewJobsService(b, *genericCredentials())
	require.NoError(t, err)
	return srv.(*jobsServer)
}

func callWait(ctx context.Context, h http.Handler, actor, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/jobs/v1/wait", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if actor != "" {
		req.Header.Set("Authorization", "Bearer "+genericToken(actor))
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}
func waitBody(cursor string) string {
	return fmt.Sprintf(`{"run_id":"r","cursor":%q,"wait_ms":50}`, cursor)
}
func readWait(t *testing.T, w *httptest.ResponseRecorder) conversation.Observation {
	t.Helper()
	require.Equal(t, 200, w.Code, w.Body.String())
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	var o conversation.Observation
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &o))
	return o
}

func TestJobWaitCursorAndScope(t *testing.T) {
	b := newWaitBackend()
	h := waitServer(t, b).HTTPHandler()
	call := func(body string) *httptest.ResponseRecorder { return callWait(t.Context(), h, "alpha/reader", body) }
	o := readWait(t, call(`{"run_id":"r"}`))
	require.True(t, o.Changed)
	require.NotEmpty(t, o.Cursor)
	require.Equal(t, "report", o.Definition.ID)
	require.Zero(t, b.registrations)
	for _, body := range []string{
		`{}`, `{"run_id":"r","cursor":"123"}`, `{"run_id":"r","run_id":"r"}`,
		`{"run_id":"r","wait_ms":0}`, `{"run_id":"r","wait_ms":5001}`, `{"run_id":"r","wait_ms":-1}`,
		`{"run_id":"r","wait_ms":1.5}`, `{"run_id":"r","wait_ms":null}`, `{"run_id":"r","resume":true}`,
		waitBody(o.Cursor + "x"), waitBody(observationCursor(interactionRef{"alpha", "other"}, 5, 7)),
		waitBody(observationCursor(interactionRef{"beta", "r"}, 5, 7)),
	} {
		require.Equal(t, 400, call(body).Code, body)
	}
	for _, actor := range []string{"alpha/callback", "alpha/operation_hint", "alpha/producer", "beta/reader"} {
		require.Equal(t, 403, callWait(t.Context(), h, actor, `{"tenant_id":"alpha","run_id":"r"}`).Code)
	}
	require.Equal(t, 401, callWait(t.Context(), h, "", waitBody(o.Cursor)).Code)
	require.Equal(t, 1, b.reads)
	b.cluster = 8
	require.Equal(t, 409, call(waitBody(o.Cursor)).Code)
	require.Zero(t, b.registrations)
	b.cluster = 5
	b.applied, b.revision = 6, 5
	require.Equal(t, 503, call(waitBody(o.Cursor)).Code)
	saved := b.row
	b.row = nil
	b.readErr = &db.CommandRejection{Code: "not_found"}
	require.Equal(t, 503, call(waitBody(o.Cursor)).Code, "a lagging replica cannot attest deletion")
	b.applied = 12
	require.Equal(t, 404, call(waitBody(o.Cursor)).Code)
	b.row, b.readErr = saved, nil
	require.Equal(t, 409, call(waitBody(o.Cursor)).Code, "regression at an already-applied position")
	b.revision = 13
	require.Equal(t, 500, call(waitBody(o.Cursor)).Code)
	b.revision = 9
	b.row.TenantID = "beta"
	require.Equal(t, 500, call(waitBody(o.Cursor)).Code)
	b.row.TenantID = "alpha"
	b.watchErr = store.ErrWatchLimit
	refused := call(waitBody(o.Cursor))
	require.Equal(t, 429, refused.Code)
	require.Equal(t, "1", refused.Header().Get("Retry-After"))
	b.watchErr = store.ErrWatchUnavailable
	require.Equal(t, 503, call(waitBody(o.Cursor)).Code)
	require.Zero(t, b.active)
}

func TestJobWaitRegistrationRaceAndLostRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newWaitBackend()
		h := waitServer(t, b).HTTPHandler()
		call := func(cursor string) conversation.Observation {
			return readWait(t, callWait(t.Context(), h, "alpha/reader", waitBody(cursor)))
		}
		initial := call("")
		start := time.Now()
		b.onRead = func() {
			require.Equal(t, 1, b.active)
			b.revision = 10
			close(b.wake) // after the snapshot, immediately before selecting
		}
		dropped := call(initial.Cursor)
		require.True(t, dropped.Changed)
		require.Equal(t, initial.Step, dropped.Step, "only the inbox changed")
		require.Equal(t, dropped, call(initial.Cursor), "resending a cursor after a lost response")
		require.Equal(t, start, time.Now())
		b.applied++ // unrelated run
		b.onRead = func() {
			time.Sleep(30 * time.Millisecond)
			close(b.wake) // snapshot installation with the same position
		}
		quiet := call(dropped.Cursor)
		require.False(t, quiet.Changed)
		require.Equal(t, dropped.Cursor, quiet.Cursor)
		require.Equal(t, 50*time.Millisecond, time.Since(start))
		b.onRead = func() {
			b.revision++
			close(b.wake)
			time.Sleep(51 * time.Millisecond) // first snapshot straddles the deadline
		}
		atDeadline := call(quiet.Cursor)
		require.True(t, atDeadline.Changed)
		require.NotEqual(t, quiet.Cursor, atDeadline.Cursor)
		require.Equal(t, 101*time.Millisecond, time.Since(start))
		require.Zero(t, b.active)
	})
}

func TestJobWaitCancellationAndShutdown(t *testing.T) {
	for _, stop := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			b := newWaitBackend()
			s := waitServer(t, b)
			stopping := make(chan struct{})
			s.waitStop = stopping
			h := s.HTTPHandler()
			cursor := readWait(t, callWait(t.Context(), h, "alpha/reader", waitBody(""))).Cursor
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			answer := make(chan int, 1)
			go func() { answer <- callWait(ctx, h, "alpha/reader", waitBody(cursor)).Code }()
			synctest.Wait()
			require.Equal(t, 1, b.active)
			require.Equal(t, 1, s.ingress.ordinary.global.waiting)
			require.Zero(t, s.ingress.ordinary.global.active)
			if stop {
				close(stopping)
			} else {
				cancel()
			}
			synctest.Wait()
			code := <-answer
			if stop {
				require.Equal(t, 503, code)
			} else {
				require.NotEqual(t, 200, code)
			}
			require.Zero(t, b.active)
			require.Zero(t, s.ingress.ordinary.global.waiting)
		})
	}
}

func TestJobWaitRechecksAccessAndRecovery(t *testing.T) {
	for _, revoked := range []bool{false, true} {
		b := newWaitBackend()
		s := waitServer(t, b)
		h := s.HTTPHandler()
		cursor := readWait(t, callWait(t.Context(), h, "alpha/reader", waitBody(""))).Cursor
		b.onRead = func() {
			b.revision++
			close(b.wake)
			if revoked {
				s.auth = &apiAuthorizer{}
			} else {
				b.cluster++
			}
		}
		w := callWait(t.Context(), h, "alpha/reader", waitBody(cursor))
		if revoked {
			require.Equal(t, http.StatusUnauthorized, w.Code)
		} else {
			require.Equal(t, http.StatusConflict, w.Code)
		}
		require.NotContains(t, w.Body.String(), "report")
		require.Zero(t, b.active)
		require.Zero(t, s.ingress.ordinary.global.waiting)
	}
}

func TestJobWaitHTTPFullAndReleased(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := DefaultJobIngressConfig()
		cfg.Subject.Concurrent = 1
		b := newWaitBackend()
		service, err := NewJobsServiceWithIngress(b, *genericCredentials(), cfg)
		require.NoError(t, err)
		s := service.(*jobsServer)
		h := s.HTTPHandler()
		snapshot := func() conversation.Observation {
			return readWait(t, callWait(t.Context(), h, "alpha/reader", waitBody("")))
		}
		body := waitBody(snapshot().Cursor)
		var cancels []context.CancelFunc
		for i := 1; i <= 4; i++ {
			ctx, cancel := context.WithCancel(t.Context())
			cancels = append(cancels, cancel)
			go callWait(ctx, h, "alpha/reader", body)
			synctest.Wait()
			require.Equal(t, i, b.active)
		}
		busy := callWait(t.Context(), h, "alpha/reader", body)
		require.Equal(t, http.StatusTooManyRequests, busy.Code)
		require.Equal(t, "1", busy.Header().Get("Retry-After"))
		require.Equal(t, 4, b.registrations)
		require.True(t, snapshot().Changed, "ordinary reads still fit")
		for _, cancel := range cancels {
			cancel()
			synctest.Wait()
		}
		require.Zero(t, b.active)
		require.Zero(t, s.ingress.ordinary.global.waiting)
		require.False(t, readWait(t, callWait(t.Context(), h, "alpha/reader", body)).Changed)
	})
}

func TestJobWaitSharedBudgetsAndReservedRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, scope := range []string{"global", "tenant", "subject"} {
			cfg := DefaultJobIngressConfig()
			switch scope {
			case "global":
				cfg.Global.Concurrent = 1
			case "tenant":
				cfg.Tenant.Concurrent = 1
			case "subject":
				cfg.Subject.Concurrent = 1
			}
			ingress, err := newJobIngress(cfg)
			require.NoError(t, err)
			l := ingress.ordinary
			p := &apiCredential{tenantID: "alpha", subject: "writer"}
			for range 4 {
				done := l.acquireFor(p, "alpha", 1, true)
				require.NotNil(t, done)
				defer done()
			}
			require.Nil(t, l.acquireFor(p, "alpha", 1, true))
			ordinary := l.acquire(p, "alpha", 1)
			require.NotNil(t, ordinary, "sleeping observers do not take ordinary slots")
			require.Nil(t, l.observationRead(p, "alpha"))
			ordinary()
			read := l.observationRead(p, "alpha")
			require.NotNil(t, read)
			require.Nil(t, l.acquire(p, "alpha", 1), "actual reads respect ordinary limits")
			for _, lane := range []*jobLane{ingress.cancellation, ingress.recovery, ingress.callback} {
				done := lane.acquire(p, "alpha", 1)
				require.NotNil(t, done)
				done()
			}
			read()
		}
		c := DefaultJobIngressConfig()
		c.MaxKeys = 1
		c.Subject.RequestsPerSecond = 1
		l := newJobLane(c)
		p := &apiCredential{tenantID: "alpha", subject: "writer"}
		done := l.acquireFor(p, "alpha", 1, true)
		require.NotNil(t, done)
		require.Nil(t, l.acquire(p, "alpha", 1), "shared rate")
		time.Sleep(2 * time.Second)
		other := &apiCredential{tenantID: "alpha", subject: "other"}
		require.Nil(t, l.acquire(other, "alpha", 1), "an idle waiter pins its identity")
		done()
		time.Sleep(time.Second)
		release := l.acquire(other, "alpha", 1)
		require.NotNil(t, release)
		release()
	})
}

func TestJobWaitQuietHTTPSAndSignal(t *testing.T) {
	cfg := apiTestConfig(t.TempDir())
	cfg.Raft.SnapshotCount = 1000
	cfg.APIAuth = genericCredentials()
	s := startAPI(t, cfg)
	c := genericClient(t, s)
	tenantAPI(t, c, "alpha")
	definitionAPI(t, c, "alpha", "job", "sha256", "", []byte("private-payload"))
	var waits atomic.Int32
	mux := s.jobs.HTTPHandler()
	tls := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/jobs/v1/wait" {
			waits.Add(1)
		}
		mux.ServeHTTP(w, r)
	}))
	defer tls.Close()
	client, err := conversation.NewClient(tls.URL, "alpha", genericToken("alpha/writer"), tls.Client())
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	req := func(id string) conversation.Request { return conversation.Request{ID: id, At: time.Now()} }
	h, err := client.WithResumableWaits().LaunchControlled(ctx, req("start"), "r", djob.ControlledLaunch{DefinitionID: "job", DefinitionRevision: 1, Paused: true})
	require.NoError(t, err)
	original, err := h.WaitForChange(ctx, "")
	require.NoError(t, err)
	require.Equal(t, db.JobPaused, original.Status)
	before := s.application.Store.LastAppliedIndex()
	quiet, err := h.WaitForChangeWithin(ctx, original.Cursor, 300*time.Millisecond)
	require.NoError(t, err)
	require.Equal(t, original.Cursor, quiet.Cursor)
	require.False(t, quiet.Changed)
	require.Equal(t, before, s.application.Store.LastAppliedIndex())
	require.EqualValues(t, 2, waits.Load())
	answer := make(chan error, 1)
	go func() {
		v, err := h.WaitForChange(ctx, quiet.Cursor)
		if err == nil && (!v.Changed || v.Status != db.JobPaused || v.Step != original.Step || v.ControlRevision != original.ControlRevision) {
			err = fmt.Errorf("unexpected paused inbox change: %+v", v)
		}
		answer <- err
	}()
	require.Eventually(t, func() bool {
		l := s.jobs.ingress.ordinary
		l.mu.Lock()
		defer l.mu.Unlock()
		return l.global.waiting == 1 && l.global.active == 0
	}, 2*time.Second, 5*time.Millisecond)
	require.NoError(t, h.Control(ctx, req("signal"), djob.JobControlChange{ExpectedRevision: 1, Signal: &djob.JobMessage{EventID: "early", Key: "payload", Data: []byte("secret")}}))
	require.NoError(t, <-answer)
	require.EqualValues(t, 3, waits.Load())
}
