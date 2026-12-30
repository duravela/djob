package server

import (
	"container/list"
	"context"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	jp "github.com/duravela/djob/pkg/proto/jobs/v1"
	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
)

// JobIngressLimit bounds one second of burst traffic and simultaneous calls.
type JobIngressLimit struct {
	RequestsPerSecond int
	BytesPerSecond    int
	Concurrent        int
}

// JobIngressConfig is local to one member. The authenticated subject and
// resolved tenant share their budgets across all Jobs RPC and HTTP surfaces.
type JobIngressConfig struct {
	Global, Tenant, Subject JobIngressLimit
	MaxKeys                 int // Maximum entries in each identity table.
}

func DefaultJobIngressConfig() JobIngressConfig {
	return JobIngressConfig{
		Global:  JobIngressLimit{1024, 32 << 20, 128},
		Tenant:  JobIngressLimit{256, 8 << 20, 32},
		Subject: JobIngressLimit{128, 4 << 20, 16},
		MaxKeys: 4096,
	}
}

// ValidateJobIngressConfig checks an explicit configuration. NewServer and
// NewJobsService treat an entirely empty configuration as the safe defaults.
func ValidateJobIngressConfig(c JobIngressConfig) error {
	for _, l := range []JobIngressLimit{c.Global, c.Tenant, c.Subject} {
		if l.RequestsPerSecond < 1 || l.RequestsPerSecond > 1_000_000 ||
			l.BytesPerSecond < maxAPIRequestBytes || l.BytesPerSecond > 1<<30 ||
			l.Concurrent < 1 || l.Concurrent > 65536 {
			return fmt.Errorf("job ingress requires 1..1000000 requests/s, 128 KiB..1 GiB/s and 1..65536 simultaneous calls per scope")
		}
	}
	if c.MaxKeys < 1 || c.MaxKeys > 65536 {
		return fmt.Errorf("job ingress identity tables require 1..65536 keys")
	}
	return nil
}

// Dedicated capacity keeps ordinary traffic from consuming the cancellation,
// operator recovery and callback budgets. These are bounded independently.
func (l JobIngressLimit) reserved() JobIngressLimit {
	return JobIngressLimit{max(1, l.RequestsPerSecond/8), max(maxAPIRequestBytes, l.BytesPerSecond/8), max(1, l.Concurrent/8)}
}

type jobIngress struct {
	ordinary, cancellation, recovery, callback *jobLane
}

func newJobIngress(c JobIngressConfig) (*jobIngress, error) {
	if c == (JobIngressConfig{}) {
		c = DefaultJobIngressConfig()
	}
	if err := ValidateJobIngressConfig(c); err != nil {
		return nil, err
	}
	g := &jobIngress{ordinary: newJobLane(c)}
	c.Global, c.Tenant, c.Subject = c.Global.reserved(), c.Tenant.reserved(), c.Subject.reserved()
	g.cancellation, g.recovery, g.callback = newJobLane(c), newJobLane(c), newJobLane(c)
	return g, nil
}

type jobIngressKey struct{ tenant, subject string }

type jobBucket struct {
	key                jobIngressKey
	requests, bytes    *rate.Limiter
	active, concurrent int
	waiting            int
	idle               *list.Element
	idleSince          time.Time
}

func newJobBucket(k jobIngressKey, l JobIngressLimit) *jobBucket {
	return &jobBucket{
		key: k, concurrent: l.Concurrent,
		requests: rate.NewLimiter(rate.Limit(l.RequestsPerSecond), l.RequestsPerSecond),
		bytes:    rate.NewLimiter(rate.Limit(l.BytesPerSecond), l.BytesPerSecond),
	}
}

// Waits share normal request and byte tokens. Their own concurrency
// allowance keeps idle connections from occupying ordinary call slots.
func (b *jobBucket) available(now time.Time, bytes int, wait bool) bool {
	space := b.active < b.concurrent
	if wait {
		space = b.waiting < min(4096, 4*b.concurrent)
	}
	return space && b.requests.TokensAt(now) >= 1 && b.bytes.TokensAt(now) >= float64(bytes)
}

// Each table keeps an idle FIFO. Reuse a slot only when the old caller has
// no in-flight work and both buckets have completely refilled. Churn cannot
// reset a budget, grow memory without bound or trigger whole-table scans.
type jobTable struct {
	limit   JobIngressLimit
	keys    map[jobIngressKey]*jobBucket
	idle    list.List
	maxKeys int
}

func (t *jobTable) candidate(k jobIngressKey, now time.Time, size int, wait bool) *jobBucket {
	if b := t.keys[k]; b != nil {
		if !b.available(now, size, wait) {
			return nil
		}
		return b
	}
	if len(t.keys) >= t.maxKeys {
		first := t.idle.Front()
		if first == nil || now.Sub(first.Value.(*jobBucket).idleSince) < time.Second {
			return nil
		}
	}
	return newJobBucket(k, t.limit)
}

func (t *jobTable) activate(b *jobBucket) {
	if b.idle != nil {
		t.idle.Remove(b.idle)
		b.idle = nil
	}
	if t.keys[b.key] == nil {
		if len(t.keys) >= t.maxKeys {
			old := t.idle.Remove(t.idle.Front()).(*jobBucket)
			delete(t.keys, old.key)
		}
		t.keys[b.key] = b
	}
}

func (b *jobBucket) count(wait bool, delta int) {
	if wait {
		b.waiting += delta
	} else {
		b.active += delta
	}
}
func (t *jobTable) release(b *jobBucket, now time.Time, wait bool) {
	b.count(wait, -1)
	if b.active == 0 && b.waiting == 0 {
		b.idleSince = now
		b.idle = t.idle.PushBack(b)
	}
}

type jobLane struct {
	refused           atomic.Uint64
	mu                sync.Mutex
	global            *jobBucket
	tenants, subjects jobTable
}

func newJobLane(c JobIngressConfig) *jobLane {
	table := func(l JobIngressLimit) jobTable {
		return jobTable{limit: l, maxKeys: c.MaxKeys, keys: make(map[jobIngressKey]*jobBucket)}
	}
	return &jobLane{global: newJobBucket(jobIngressKey{}, c.Global), tenants: table(c.Tenant), subjects: table(c.Subject)}
}

// Preflight all scopes at one instant under the same lock. Refusing one
// subject must not spend another subject's tenant or member capacity.
func (l *jobLane) acquire(p *apiCredential, tenant string, size int) func() {
	return l.acquireFor(p, tenant, size, false)
}
func (l *jobLane) acquireFor(p *apiCredential, tenant string, size int, wait bool) func() {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	if !l.global.available(now, size, wait) {
		return nil
	}
	subject := l.subjects.candidate(jobIngressKey{p.tenantID, p.subject}, now, size, wait)
	if subject == nil {
		return nil
	}
	var account *jobBucket
	if tenant != "" {
		account = l.tenants.candidate(jobIngressKey{tenant: tenant}, now, size, wait)
		if account == nil {
			return nil
		}
		l.tenants.activate(account)
	}
	l.subjects.activate(subject)
	for _, b := range []*jobBucket{l.global, subject, account} {
		if b != nil {
			b.requests.AllowN(now, 1)
			b.bytes.AllowN(now, size)
			b.count(wait, 1)
		}
	}
	return func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		now := time.Now()
		l.global.count(wait, -1)
		l.subjects.release(subject, now, wait)
		if account != nil {
			l.tenants.release(account, now, wait)
		}
	}
}

// A registered waiter pins its two identity buckets. During each database
// read it must also fit the ordinary concurrency limits. A broadcast cannot
// cause more simultaneous reads than the same number of ordinary Get calls.
// Request and byte tokens were already charged once on admission.
func (l *jobLane) observationRead(p *apiCredential, tenant string) func() {
	l.mu.Lock()
	defer l.mu.Unlock()
	buckets := [3]*jobBucket{l.global, l.tenants.keys[jobIngressKey{tenant: tenant}], l.subjects.keys[jobIngressKey{p.tenantID, p.subject}]}
	for _, b := range buckets {
		if b == nil || b.waiting == 0 || b.active >= b.concurrent {
			return nil
		}
	}
	for _, b := range buckets {
		b.active++
	}
	return func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		for _, b := range buckets {
			b.active--
		}
	}
}

// Measure the HTTP body or uncompressed gRPC payload prior to decoding.
// Re-encoding a protobuf alone can undercount the original request.
type jobBodyKey struct{}

type jobRPCStats struct{}

func (jobRPCStats) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	switch info.FullMethodName {
	case jp.Jobs_Mutate_FullMethodName, jp.Jobs_Get_FullMethodName, jp.Jobs_List_FullMethodName:
		return context.WithValue(ctx, jobBodyKey{}, new(atomic.Int64))
	}
	return ctx
}
func (jobRPCStats) HandleRPC(ctx context.Context, event stats.RPCStats) {
	if payload, ok := event.(*stats.InPayload); ok {
		if n, ok := ctx.Value(jobBodyKey{}).(*atomic.Int64); ok {
			n.Store(int64(payload.Length))
		}
	}
}
func (jobRPCStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (jobRPCStats) HandleConn(context.Context, stats.ConnStats)                       {}

type jobBody struct {
	io.ReadCloser
	size atomic.Int64
}

func (b *jobBody) Read(dst []byte) (int, error) {
	n, err := b.ReadCloser.Read(dst)
	b.size.Add(int64(n))
	return n, err
}

// JobsHTTPHandler preserves the actual credential source and counts JSON input.
func JobsHTTPHandler(next http.Handler) http.Handler {
	return SchedulerHTTPHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b := &jobBody{ReadCloser: http.MaxBytesReader(w, r.Body, maxAPIRequestBytes)}
		r = r.WithContext(context.WithValue(r.Context(), jobBodyKey{}, &b.size))
		r.Body = b
		next.ServeHTTP(w, r)
	}))
}

const jobIngressBusy = "job ingress limit reached; retry after one second"

func (s *jobsServer) admitJob(ctx context.Context, p *apiCredential, tenant string, size int, recovery bool) (func(), error) {
	return s.admitJobRequest(ctx, p, tenant, size, recovery, false)
}

func (s *jobsServer) admitJobRequest(ctx context.Context, p *apiCredential, tenant string, size int, recovery, wait bool) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, apiError(err)
	}
	if n, ok := ctx.Value(jobBodyKey{}).(*atomic.Int64); ok {
		size = max(size, int(n.Load()))
	}
	if size > maxAPIRequestBytes || size < 0 {
		return nil, status.Error(codes.ResourceExhausted, "request exceeds 128 KiB")
	}
	if s.ingress == nil {
		return nil, status.Error(codes.Unavailable, "job ingress is not ready")
	}
	lane := s.ingress.ordinary
	switch {
	case p.role == APICallback || p.role == APIOperationHint:
		lane = s.ingress.callback
	case recovery && p.role == APIOperator:
		lane = s.ingress.recovery
	case recovery:
		lane = s.ingress.cancellation
	}
	if done := lane.acquireFor(p, tenant, size, wait); done != nil {
		return done, nil
	}
	lane.refused.Add(1)
	_ = grpc.SetTrailer(ctx, metadata.Pairs("retry-after", "1"))
	return nil, status.Error(codes.ResourceExhausted, jobIngressBusy)
}
