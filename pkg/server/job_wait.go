package server

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/duravela/djob/pkg/db"
	"github.com/duravela/djob/pkg/store"
	"github.com/duravela/djob/sdk/go/conversation"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// An optional backend contract keeps existing JobsBackend implementations
// source compatible. ObserveJob reads metadata and the two positions in one
// transaction. WatchJob supplies a coalesced hint, never a run or an outcome.
type jobObserver interface {
	ObserveJob(tenant, runID string) (run *db.JobObservation, applied, revision uint64, err error)
	WatchJob(tenant, runID string) (wake <-chan struct{}, release func(), err error)
}

type waitRequest struct {
	interactionRef
	Cursor string `json:"cursor"`
	WaitMS *int   `json:"wait_ms,omitempty"`
}

const maxJobWait = 5 * time.Second

func (s *jobsServer) observationCluster() uint64 {
	if s.membership != nil {
		return s.membership.ClusterID()
	}
	// Standalone HTTP services must explicitly supply the recovery identity.
	if b, ok := s.backend.(interface{ JobObservationClusterID() uint64 }); ok {
		return b.JobObservationClusterID()
	}
	return 0
}

// This token is a read position, never a capability. Its checksum detects
// accidental changes or cursor reuse across different jobs. Authorization
// and scope checks apply independently on every request.
func observationCursor(ref interactionRef, cluster, revision uint64) string {
	var b [17 + sha256.Size]byte
	b[0] = 1
	binary.BigEndian.PutUint64(b[1:9], cluster)
	binary.BigEndian.PutUint64(b[9:17], revision)
	scope, _ := json.Marshal([2]string{ref.TenantID, ref.RunID})
	sum := sha256.Sum256(append(b[:17:17], scope...))
	copy(b[17:], sum[:])
	return base64.RawURLEncoding.EncodeToString(b[:])
}

func (q waitRequest) position(cluster uint64) (uint64, error) {
	if q.Cursor == "" {
		return 0, nil
	}
	enc := base64.RawURLEncoding
	invalid := invalidHTTP("invalid cursor for job")
	if len(q.Cursor) != enc.EncodedLen(17+sha256.Size) {
		return 0, invalid
	}
	raw, err := enc.DecodeString(q.Cursor)
	if err != nil || len(raw) != 17+sha256.Size {
		return 0, invalid
	}
	origin, revision := binary.BigEndian.Uint64(raw[1:9]), binary.BigEndian.Uint64(raw[9:17])
	if q.Cursor != observationCursor(q.interactionRef, origin, revision) {
		return 0, invalid
	}
	if origin != cluster {
		return 0, status.Error(codes.Aborted, "job cursor belongs to a different recovery cluster")
	}
	return revision, nil
}

func (s *jobsServer) jobWaitHTTP(w http.ResponseWriter, r *http.Request) {
	var q waitRequest
	p, err := s.interactionRequest(w, r, &q, &q.interactionRef, APIReader)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	// Initial snapshots are ordinary reads. A resumed wait uses the same
	// request and byte budgets but occupies a separate, bounded waiter slot.
	done, err := s.admitJobRequest(r.Context(), p, q.TenantID, 0, false, q.Cursor != "")
	if err != nil {
		writeAPIError(w, err)
		return
	}
	defer done()
	b, ok := s.backend.(jobObserver)
	cluster := s.observationCluster()
	if !ok || cluster == 0 {
		writeAPIError(w, status.Error(codes.Unavailable, "job observation is unavailable"))
		return
	}
	out, err := s.observeUntil(r.Context(), p, b, cluster, q)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	// Session expiry, logout and credential changes apply to long-held reads.
	if q.Cursor != "" {
		current, err := s.authenticate(r.Context())
		if err != nil {
			writeAPIError(w, err)
			return
		}
		if _, err = jobScope(current, q.TenantID, APIReader, false, false, false, false); err != nil {
			writeAPIError(w, err)
			return
		}
		if current.subject != p.subject || current.tenantID != p.tenantID {
			writeAPIError(w, status.Error(codes.PermissionDenied, "job observer changed"))
			return
		}
		if cluster != s.observationCluster() {
			writeAPIError(w, status.Error(codes.Aborted, "job recovery cluster changed"))
			return
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

func (s *jobsServer) observeUntil(ctx context.Context, p *apiCredential, b jobObserver, cluster uint64, q waitRequest) (*conversation.Observation, error) {
	wait := maxJobWait
	if q.WaitMS != nil {
		if *q.WaitMS < 1 || *q.WaitMS > int(maxJobWait/time.Millisecond) {
			return nil, invalidHTTP("wait_ms must be 1..5000")
		}
		wait = time.Duration(*q.WaitMS) * time.Millisecond
	}
	position, err := q.position(cluster)
	if err != nil {
		return nil, err
	}
	end := time.Now().Add(wait)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		select {
		case <-s.waitStop:
			return nil, status.Error(codes.Unavailable, "job observer stopped")
		default:
		}
		out, err := s.observeOnce(ctx, p, b, cluster, q, position, end)
		if err != nil || out != nil {
			return out, err
		}
	}
}

// A nil observation with no error requests a fresh read, never a new timeout.
func (s *jobsServer) observeOnce(ctx context.Context, p *apiCredential, b jobObserver, cluster uint64, q waitRequest, position uint64, end time.Time) (*conversation.Observation, error) {
	// Subscribe before reading. A commit between registration and read
	// is either visible in this snapshot or closes this very channel.
	var wake <-chan struct{}
	if q.Cursor != "" && time.Now().Before(end) {
		ch, release, err := b.WatchJob(q.TenantID, q.RunID)
		if errors.Is(err, store.ErrWatchLimit) {
			s.ingress.ordinary.refused.Add(1)
			return nil, status.Error(codes.ResourceExhausted, jobIngressBusy)
		}
		if err != nil {
			return nil, status.Error(codes.Unavailable, "job observer unavailable")
		}
		defer release()
		wake = ch
	}
	// No read transaction, payload or ordinary concurrency slot is held
	// while sleeping. Check the latest committed position even at timeout.
	done := func() {}
	if q.Cursor != "" {
		done = s.ingress.ordinary.observationRead(p, q.TenantID)
		if done == nil {
			s.ingress.ordinary.refused.Add(1)
			return nil, status.Error(codes.ResourceExhausted, jobIngressBusy)
		}
	}
	run, applied, revision, err := b.ObserveJob(q.TenantID, q.RunID)
	done()
	if errors.Is(err, store.ErrWatchUnavailable) {
		return nil, status.Error(codes.Unavailable, "job observer unavailable")
	}
	if position > applied {
		return nil, status.Error(codes.Unavailable, "replica has not reached job cursor")
	}
	if err != nil {
		return nil, err
	}
	if run == nil || revision > applied || run.TenantID != q.TenantID || run.ID != q.RunID {
		return nil, status.Error(codes.Internal, "invalid job observation")
	}
	if revision < position {
		return nil, status.Error(codes.Aborted, "job cursor invalidated by recovery")
	}
	changed := q.Cursor == "" || revision != position
	left := time.Until(end)
	if !changed && left <= 0 && wake != nil {
		// The first read straddled the deadline. Take the final snapshot
		// without resubscribing, just as when the timer fires below.
		return nil, nil
	}
	if changed || left <= 0 {
		return jobObservation(run, observationCursor(q.interactionRef, cluster, revision), changed), nil
	}
	timer := time.NewTimer(left)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.waitStop:
		return nil, status.Error(codes.Unavailable, "job observer stopped")
	case <-wake:
	case <-timer.C:
	}
	return nil, nil
}

func jobObservation(r *db.JobObservation, cursor string, changed bool) *conversation.Observation {
	v := &conversation.Observation{
		TenantID: r.TenantID, RunID: r.ID, Cursor: cursor, Changed: changed, Status: r.Status, Step: r.Step,
		Definition:  conversation.Definition{ID: r.Definition.ID, Revision: r.Definition.Revision, Handler: r.Definition.Handler, Version: r.Definition.HandlerVersion},
		ActionCount: r.ActionCount, AttemptCount: r.AttemptCount, CancelRequested: r.CancelRequested, WakeAt: r.WakeAt,
	}
	if c := r.Control; c != nil {
		v.ControlRevision = c.Revision
		v.PauseRequested = c.PauseRequested
	}
	if a := r.PendingAction; a != nil {
		v.PendingActionStatus = a.Status
	}
	if g := r.Lifecycle; g != nil {
		v.GrantRevision = g.Revision
		v.Deadline = g.Deadline
		v.ExpiryCause = g.ExpiryCause
	}
	return v
}
