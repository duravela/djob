package server

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/duravela/djob/pkg/db"
	jp "github.com/duravela/djob/pkg/proto/jobs/v1"
	djob "github.com/duravela/djob/sdk/go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

type lifecycleReader interface {
	GetJobLifecyclePolicy(tenant string) (*djob.JobLifecyclePolicy, error)
	GetJobLifecycleUsage(tenant string) (*djob.JobLifecycleUsage, error)
}

type lifecycleRef struct {
	TenantID string  `json:"tenant_id"`
	RunID    *string `json:"run_id,omitempty"`
}

func (s *jobsServer) registerLifecycleHTTP(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/jobs/v1/diagnostics", s.jobDiagnosticsHTTP)
	for _, path := range []string{"", "/change", "/audit"} {
		mux.HandleFunc("POST /api/jobs/v1/lifecycle"+path, s.lifecycleHTTP(path))
	}
}

func (s *jobsServer) lifecycleHTTP(path string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Vary", "Authorization")
		p, err := s.authenticate(r.Context())
		if err != nil {
			writeAPIError(w, err)
			return
		}
		var q struct {
			lifecycleRef
			Command json.RawMessage         `json:"command"`
			Change  djob.JobLifecycleChange `json:"change"`
		}
		var audit struct {
			TenantID  string `json:"tenant_id"`
			RequestID string `json:"request_id"`
		}
		var body any = &q.lifecycleRef
		role := APIReader
		switch path {
		case "/change":
			role, body = APIOperator, &q
		case "/audit":
			role, body = APIOperator, &audit
		}
		size, err := readJobJSON(w, r, body)
		if err != nil {
			writeAPIError(w, err)
			return
		}
		if path == "/audit" {
			if apiID(audit.RequestID) != nil || len(audit.RequestID) > 240 {
				writeAPIError(w, invalidHTTP("expected a lifecycle request_id"))
				return
			}
			q.TenantID = audit.TenantID
		}
		// Tenant operators can manage existing grants. The platform owns
		// the ceilings and the decision to migrate a legacy run.
		change := q.Change
		platform := change.Policy != nil || change.Adopt
		q.TenantID, err = jobScope(p, q.TenantID, role, platform, false, false, false)
		if err != nil {
			writeAPIError(w, err)
			return
		}
		if q.RunID != nil && apiID(*q.RunID) != nil {
			writeAPIError(w, invalidHTTP("invalid run_id"))
			return
		}
		var meta jp.Command
		if path == "/change" {
			if !validLifecycleChange(q.RunID, change) || protojson.Unmarshal(q.Command, &meta) != nil {
				writeAPIError(w, invalidHTTP("expected command metadata, an audit reason and one scoped lifecycle change"))
				return
			}
		}
		done, err := s.admitJob(r.Context(), p, q.TenantID, size, change.Revoke)
		if err != nil {
			writeAPIError(w, err)
			return
		}
		defer done()
		if s.backend == nil {
			writeAPIError(w, status.Error(codes.Unavailable, "job storage is not ready"))
			return
		}
		var result any
		switch path {
		case "/change":
			result, err = s.changeLifecycle(r, p, q.lifecycleRef, &meta, change)
		case "/audit":
			result, err = s.readLifecycleAudit(q.TenantID, audit.RequestID)
		default:
			result, err = s.readLifecycle(q.lifecycleRef)
		}
		if err != nil {
			writeAPIError(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(result)
	}
}

func (s *jobsServer) readLifecycleAudit(tenant, requestID string) (djob.JobLifecycleAudit, error) {
	id := jobRequestID(tenant, requestID)
	rec, err := s.backend.GetJobRecord(db.JobRecordQuery{Kind: db.JobResolutionRecord, TenantID: tenant, ID: id})
	if err != nil {
		return djob.JobLifecycleAudit{}, err
	}
	v := rec.Resolution
	if v == nil || v.RequestID != id || v.TenantID != tenant || v.LifecycleOperation == "" ||
		(v.LifecyclePolicy != nil && v.LifecyclePolicy.TenantID != tenant) {
		return djob.JobLifecycleAudit{}, status.Error(codes.NotFound, "lifecycle audit unavailable")
	}
	return djob.JobLifecycleAudit{
		TenantID: tenant, RunID: v.RunID, RequestID: requestID, Actor: v.Actor, At: v.At, Reason: v.Reason,
		Operation: v.LifecycleOperation, Revision: v.LifecycleRevision, Policy: v.LifecyclePolicy, Status: v.Status,
		ExpiresAt: v.LifecycleExpiresAt,
	}, nil
}

// Reject mixed operations before selecting the reserved revocation lane.
// The state machine independently validates the command and its revision.
func validLifecycleChange(id *string, v djob.JobLifecycleChange) bool {
	if strings.TrimSpace(v.Reason) == "" || len(v.Reason) > 4096 {
		return false
	}
	switch {
	case v.Policy != nil:
		return id == nil && !v.Revoke && !v.Adopt && v.Extend == 0 &&
			v.Policy.TenantID == "" && v.Policy.Revision == 0
	case id == nil:
		return false
	case v.Adopt:
		return !v.Revoke && v.Extend == 0 && v.ExpectedRevision == 0
	case v.Revoke:
		return v.Extend == 0
	default:
		return v.Extend > 0
	}
}

func (s *jobsServer) changeLifecycle(r *http.Request, p *apiCredential, ref lifecycleRef, meta *jp.Command, change djob.JobLifecycleChange) (any, error) {
	op := &db.LifecycleJob{TenantID: ref.TenantID, Actor: p.subject, Change: change}
	if ref.RunID != nil {
		op.RunID = *ref.RunID
	}
	result, err := s.commitJobCommand(r.Context(), meta, ref.TenantID, &db.JobCommand{Lifecycle: op})
	if err != nil {
		return nil, err
	}
	if ref.RunID == nil {
		if result.LifecyclePolicy == nil || result.LifecyclePolicy.TenantID != ref.TenantID {
			return nil, status.Error(codes.Internal, "lifecycle receipt does not match tenant")
		}
	} else if result.Run == nil || result.Run.TenantID != ref.TenantID || result.Run.ID != *ref.RunID {
		return nil, status.Error(codes.Internal, "lifecycle receipt does not match run")
	}
	// The receipt remains verifiable even after a run has been compacted.
	return struct {
		lifecycleRef
		RequestID string `json:"request_id"`
	}{ref, meta.RequestId}, nil
}

func (s *jobsServer) readLifecycle(ref lifecycleRef) (any, error) {
	if ref.RunID == nil {
		reader, ok := s.backend.(lifecycleReader)
		if !ok {
			return nil, status.Error(codes.Unimplemented, "job lifecycle settings unavailable")
		}
		policy, err := reader.GetJobLifecyclePolicy(ref.TenantID)
		if err != nil {
			return nil, err
		}
		usage, err := reader.GetJobLifecycleUsage(ref.TenantID)
		if err != nil {
			return nil, err
		}
		if policy == nil || usage == nil || policy.TenantID != ref.TenantID || usage.TenantID != ref.TenantID {
			return nil, status.Error(codes.Internal, "lifecycle settings do not match tenant")
		}
		return djob.JobLifecycleSettings{Policy: *policy, Usage: *usage}, nil
	}
	rec, err := s.backend.GetJobRecord(db.JobRecordQuery{Kind: db.JobRunRecord, TenantID: ref.TenantID, ID: *ref.RunID})
	if err != nil {
		return nil, err
	}
	run := rec.Run
	if run == nil || run.ID != *ref.RunID || run.TenantID != ref.TenantID ||
		(run.Lifecycle != nil && run.Lifecycle.Policy.TenantID != ref.TenantID) {
		return nil, status.Error(codes.Internal, "lifecycle record does not match run")
	}
	return djob.JobLifecycleSnapshot{
		TenantID: ref.TenantID, RunID: run.ID, Status: run.Status, Step: run.Step,
		AttemptCount: run.AttemptCount, ActionCount: run.ActionCount,
		Legacy: run.Lifecycle == nil, Lifecycle: run.Lifecycle,
	}, nil
}
