package server

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"time"

	"github.com/duravela/djob/pkg/db"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Keep existing JobsBackend implementations compatible. A series of independent
// Get calls cannot establish which constraints applied in the same snapshot.
type jobDiagnosticsReader interface {
	JobDiagnostics(tenant, runID string, after []byte, limit int, platform bool, now time.Time) (db.JobDiagnosticsPage, error)
}

type diagnosticsQuery struct {
	lifecycleRef
	PageSize  *int    `json:"page_size,omitempty"`
	PageToken *string `json:"page_token,omitempty"`
}

type diagnosticsResponse struct {
	db.JobDiagnosticsPage
	NextPageToken string `json:"next_page_token,omitempty"`
}

// The checksum detects position damage and accidental reuse across queries.
// The caller must still authenticate, and storage validates the tenant key.
func diagnosticsToken(tenant string, platform bool, cursor []byte) string {
	data, _ := json.Marshal([]any{"jobs/diagnostics/v1", tenant, platform, cursor})
	sum := sha256.Sum256(data)
	return jobPageToken(sum[:], cursor)
}

func (q diagnosticsQuery) selection(platform bool) (runID string, after []byte, limit int, err error) {
	if q.RunID != nil {
		if apiID(*q.RunID) != nil || q.PageSize != nil || q.PageToken != nil {
			return "", nil, 0, invalidHTTP("expected one run_id without pagination")
		}
		return *q.RunID, nil, 1, nil
	}
	limit = db.MaxJobDiagnosticsPage
	if q.PageSize != nil {
		limit = *q.PageSize
		if limit < 1 || limit > db.MaxJobDiagnosticsPage {
			return "", nil, 0, invalidHTTP("expected page_size between 1 and 16")
		}
	}
	if q.PageToken != nil {
		token := *q.PageToken
		if len(token) > 4096 {
			return "", nil, 0, invalidHTTP("invalid diagnostics page token")
		}
		raw, err := base64.RawURLEncoding.DecodeString(token)
		if err != nil || len(raw) <= sha256.Size || token != diagnosticsToken(q.TenantID, platform, raw[sha256.Size:]) {
			return "", nil, 0, invalidHTTP("invalid diagnostics page token for this scope")
		}
		after = raw[sha256.Size:]
	}
	return "", after, limit, nil
}

func validDiagnosticScope(page db.JobDiagnosticsPage, tenant, runID string, platform bool) bool {
	if page.TenantID != tenant || page.Policy.TenantID != tenant || page.Usage.TenantID != tenant ||
		!page.ValidContinuation() || runID != "" && (len(page.Runs) != 1 || page.Runs[0].RunID != runID || len(page.NextCursor) != 0) {
		return false
	}
	seen := make(map[string]bool, len(page.Runs))
	for _, row := range page.Runs {
		if row.TenantID != tenant || apiID(row.RunID) != nil || seen[row.RunID] || row.Legacy != (row.Lifecycle == nil) ||
			row.Lifecycle != nil && (row.Lifecycle.Policy.TenantID != tenant || row.Lifecycle.Reason != "") {
			return false
		}
		seen[row.RunID] = true
		for _, resource := range row.Resources {
			if (resource.OwnerTenantID == "") != (resource.OwnerRunID == "") ||
				resource.OwnerTenantID != "" && !platform {
				return false
			}
		}
	}
	return true
}

func (s *jobsServer) jobDiagnosticsHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Vary", "Authorization")
	p, err := s.authenticate(r.Context())
	if err != nil {
		writeAPIError(w, err)
		return
	}
	var q diagnosticsQuery
	size, err := readJobJSON(w, r, &q)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	if err := apiID(q.TenantID); err != nil {
		writeAPIError(w, err)
		return
	}
	tenant, err := jobScope(p, q.TenantID, APIReader, false, false, false, false)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	done, err := s.admitJob(r.Context(), p, tenant, size, false)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	defer done()
	platform := p.role == APIOperator && p.tenantID == ""
	runID, after, limit, err := q.selection(platform)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	reader, ok := s.backend.(jobDiagnosticsReader)
	if !ok {
		writeAPIError(w, status.Error(codes.Unavailable, "job diagnostics unavailable"))
		return
	}
	now := time.Now().UTC()
	page, err := reader.JobDiagnostics(tenant, runID, after, limit, platform, now)
	if err != nil {
		if status.Code(apiError(err)) == codes.Internal {
			err = status.Error(codes.Internal, "cannot inspect the job diagnostics snapshot")
		}
		writeAPIError(w, err)
		return
	}
	if len(page.Runs) > limit || page.AppliedIndex == 0 || !page.ObservedAt.Equal(now) || !validDiagnosticScope(page, tenant, runID, platform) ||
		len(page.NextCursor) != 0 && bytes.Compare(page.NextCursor, after) <= 0 {
		writeAPIError(w, status.Error(codes.Internal, "diagnostics do not match the authorized query"))
		return
	}
	if page.Runs == nil {
		page.Runs = []db.JobDiagnostic{}
	}
	data, err := json.Marshal(diagnosticsResponse{page, diagnosticsToken(tenant, platform, page.NextCursor)})
	if err != nil {
		writeAPIError(w, status.Error(codes.Internal, "cannot encode job diagnostics"))
		return
	}
	if len(data) > maxJobReplyBytes {
		writeAPIError(w, status.Error(codes.ResourceExhausted, "diagnostics exceed response budget; request a smaller page"))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(data)
}
