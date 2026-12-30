package console

import (
	"bytes"
	"encoding/json"
	"math"
	"net/http"
	"strconv"
	"time"

	djob "github.com/duravela/djob/sdk/go"
	"github.com/duravela/djob/sdk/go/conversation"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"
)

// The standard decoder accepts duplicate keys, case aliases and null in
// scalar fields. Use the same structural checks as the Jobs JSON API before
// decoding the original bytes, so integer durations never pass through float64.
func jobConsoleObject(data []byte, target any) bool {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	return validJobConsoleJSON(data) && decoder.Decode(target) == nil
}

func validJobConsoleJSON(data []byte) bool {
	var object structpb.Struct
	if (protojson.UnmarshalOptions{RecursionLimit: 20}).Unmarshal(data, &object) != nil {
		return false
	}
	for name, value := range object.Fields {
		if !consoleField(name, value) {
			return false
		}
	}
	return true
}

func consoleField(name string, value *structpb.Value) bool {
	for _, c := range name {
		if c != '_' && (c < 'a' || c > 'z') {
			return false
		}
	}
	switch v := value.Kind.(type) {
	case *structpb.Value_NullValue:
		return false
	case *structpb.Value_ListValue:
		for _, item := range v.ListValue.Values {
			if !consoleField(name, item) {
				return false
			}
		}
	case *structpb.Value_StructValue:
		for key, child := range v.StructValue.Fields {
			if !consoleField(key, child) {
				return false
			}
		}
	}
	return true
}

func consoleJobBody(w http.ResponseWriter, r *http.Request, target any) bool {
	body, err := readBody(w, r, maxRequest)
	if err != nil || r.URL.RawQuery != "" || !jobConsoleObject(body, target) {
		problem(w, 400, "expected one job request without query parameters")
		return false
	}
	return true
}

type diagnosticsQuery struct {
	TenantID  string  `json:"tenant_id"`
	RunID     *string `json:"run_id,omitempty"`
	PageToken *string `json:"page_token,omitempty"`
	PageSize  *int    `json:"page_size,omitempty"`
}

func (s *Server) diagnostics(w http.ResponseWriter, r *http.Request, sess *session) {
	var q diagnosticsQuery
	if !consoleJobBody(w, r, &q) {
		return
	}
	if !boundedName(q.TenantID, 256) ||
		q.RunID != nil && (!boundedName(*q.RunID, 256) || q.PageToken != nil || q.PageSize != nil) ||
		q.PageToken != nil && !boundedName(*q.PageToken, 4096) ||
		q.PageSize != nil && (*q.PageSize < 1 || *q.PageSize > 16) {
		problem(w, 400, "select a tenant and either a run or a page of 1 to 16 jobs")
		return
	}
	platform := platformSession(sess)
	if !platform && (sess.identity.TenantID != q.TenantID ||
		sess.identity.Role != "reader" && sess.identity.Role != "writer" && sess.identity.Role != "operator") {
		problem(w, 403, "this session cannot inspect the requested tenant")
		return
	}
	s.consoleJobRead(w, r, sess, "diagnostics", q, func(body []byte) bool {
		return q.matches(body, platform)
	})
}

// Validate scope for the entire snapshot before exposing any row. Leave
// execution metadata and the opaque continuation in their original wire form.
func (q diagnosticsQuery) matches(body []byte, platform bool) bool {
	type scope struct {
		TenantID string `json:"tenant_id"`
	}
	var page struct {
		scope
		Policy       scope     `json:"policy"`
		Usage        scope     `json:"usage"`
		ObservedAt   time.Time `json:"observed_at"`
		AppliedIndex uint64    `json:"applied_index,string"`
		Next         string    `json:"next_page_token"`
		Runs         []struct {
			scope
			RunID     string `json:"run_id"`
			Legacy    bool   `json:"legacy"`
			Lifecycle *struct {
				Policy scope  `json:"policy"`
				Reason string `json:"reason"`
			} `json:"lifecycle"`
			Resources []struct {
				OwnerTenant string `json:"owner_tenant_id"`
				OwnerRun    string `json:"owner_run_id"`
			} `json:"resources"`
		} `json:"runs"`
	}
	if !validJobConsoleJSON(body) || json.Unmarshal(body, &page) != nil || page.TenantID != q.TenantID || page.ObservedAt.IsZero() || page.AppliedIndex == 0 ||
		page.Policy.TenantID != q.TenantID || page.Usage.TenantID != q.TenantID || page.Runs == nil ||
		len(page.Runs) > 16 || q.PageSize != nil && len(page.Runs) > *q.PageSize ||
		q.RunID != nil && (len(page.Runs) != 1 || page.Runs[0].RunID != *q.RunID || page.Next != "") ||
		page.Next != "" && (len(page.Runs) == 0 || !boundedName(page.Next, 4096)) || q.PageToken != nil && page.Next == *q.PageToken {
		return false
	}
	seen := make(map[string]bool)
	for _, run := range page.Runs {
		if run.TenantID != q.TenantID || !boundedName(run.RunID, 256) || seen[run.RunID] ||
			run.Legacy != (run.Lifecycle == nil) || run.Lifecycle != nil && (run.Lifecycle.Policy.TenantID != q.TenantID || run.Lifecycle.Reason != "") {
			return false
		}
		seen[run.RunID] = true
		for _, resource := range run.Resources {
			if (resource.OwnerTenant == "") != (resource.OwnerRun == "") ||
				!platform && resource.OwnerTenant != "" {
				return false
			}
		}
	}
	return true
}

type lifecycleAuditQuery struct {
	TenantID  string `json:"tenant_id"`
	RequestID string `json:"request_id"`
}

func (s *Server) lifecycleAudit(w http.ResponseWriter, r *http.Request, sess *session) {
	var q lifecycleAuditQuery
	if !consoleJobBody(w, r, &q) {
		return
	}
	if !boundedName(q.TenantID, 256) || !boundedName(q.RequestID, 240) {
		problem(w, 400, "select a tenant and lifecycle request ID")
		return
	}
	if sess.identity.Role != "operator" || !platformSession(sess) && sess.identity.TenantID != q.TenantID {
		problem(w, 403, "lifecycle audits require an operator for this tenant")
		return
	}
	s.consoleJobRead(w, r, sess, "lifecycle/audit", q, q.matches)
}

func (q lifecycleAuditQuery) matches(body []byte) bool {
	var audit djob.JobLifecycleAudit
	if !jobConsoleObject(body, &audit) || audit.RequestID != q.RequestID || audit.TenantID != q.TenantID ||
		!boundedName(audit.Actor, 256) || !boundedName(audit.Reason, 4096) || audit.At.IsZero() || audit.Revision == 0 {
		return false
	}
	switch audit.Operation {
	case "policy":
		return audit.Policy != nil && audit.Policy.TenantID == q.TenantID && audit.Policy.Revision == audit.Revision && audit.RunID == ""
	case "adopt", "extend", "revoke":
		return audit.Policy == nil && boundedName(audit.RunID, 256) && !audit.ExpiresAt.IsZero() && audit.Status != ""
	}
	return false
}

func (s *Server) consoleJobRead(w http.ResponseWriter, r *http.Request, sess *session, path string, q any, matches func([]byte) bool) {
	data, _ := json.Marshal(q)
	sess.mu.Lock()
	start := sess.controller
	sess.mu.Unlock()
	response, index, err := s.request(r.Context(), sess.credential(), start, path, http.MethodPost, data, true)
	sess.mu.Lock()
	sess.controller = index
	sess.mu.Unlock()
	if err != nil {
		problem(w, 502, err.Error())
		return
	}
	if response.status < 400 && (response.status != 200 || !matches(response.body)) {
		problem(w, 502, "controller response does not match the requested job scope")
		return
	}
	w.Header().Set("X-Djob-Controller", s.controllers[index].String())
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(response.status)
	_, _ = w.Write(response.body)
}

// Restrict the console to one reviewed run operation. No policy replacement,
// caller-selected command metadata or extra operation fields are accepted.
type runLifecycleChange struct {
	Revision string         `json:"expected_revision"`
	Reason   string         `json:"reason"`
	Adopt    *bool          `json:"adopt,omitempty"`
	Revoke   *bool          `json:"revoke,omitempty"`
	Extend   *time.Duration `json:"extend_ns,omitempty"`
}

func (c runLifecycleChange) valid() bool {
	revision, err := strconv.ParseUint(c.Revision, 10, 64)
	if err != nil || revision == math.MaxUint64 || c.Revision != strconv.FormatUint(revision, 10) || !boundedName(c.Reason, 4096) {
		return false
	}
	switch {
	case c.Adopt != nil:
		return *c.Adopt && revision == 0 && c.Extend == nil && c.Revoke == nil
	case c.Revoke != nil:
		return *c.Revoke && revision > 0 && c.Extend == nil
	default:
		if c.Extend == nil || *c.Extend <= 0 || revision == 0 {
			return false
		}
		// A browser may reopen this review on another console. Decimal
		// nanoseconds must display exactly as they will be committed,
		// including whole-minute extensions beyond 2^53 nanoseconds.
		ns := int64(*c.Extend)
		return strconv.FormatFloat(float64(ns), 'f', -1, 64) == strconv.FormatInt(ns, 10)
	}
}

type lifecyclePreparation struct {
	TenantID string             `json:"tenant_id"`
	RunID    string             `json:"run_id"`
	Change   runLifecycleChange `json:"change"`
}

type lifecycleMutation struct {
	lifecyclePreparation
	Command conversation.Request `json:"command"`
}

func (s *Server) prepareLifecycle(w http.ResponseWriter, r *http.Request, sess *session) {
	if sess.identity.Role != "operator" {
		problem(w, 403, "lifecycle changes require an operator")
		return
	}
	var q lifecyclePreparation
	if !consoleJobBody(w, r, &q) {
		return
	}
	if !boundedName(q.TenantID, 256) || !boundedName(q.RunID, 256) || !q.Change.valid() {
		problem(w, 400, "provide a tenant, run, grant revision, reason and exactly one lifecycle change")
		return
	}
	if !platformSession(sess) && (q.TenantID != sess.identity.TenantID || q.Change.Adopt != nil) {
		problem(w, 403, "this session cannot manage the requested grant")
		return
	}
	id, err := randomID()
	if err != nil {
		problem(w, 500, "cannot prepare lifecycle request identity")
		return
	}
	command := conversation.Request{ID: "console/" + id, At: time.Now().UTC()}
	data, err := json.Marshal(lifecycleMutation{q, command})
	if err != nil || len(data) > maxRequest {
		problem(w, 400, "prepared lifecycle change exceeds the controller request limit")
		return
	}
	p := &pendingMutation{RequestID: command.ID, Request: data, State: "prepared", Endpoint: "lifecycle/change"}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if !retainPreparedLocked(r.Context(), sess, p) {
		problem(w, 409, "review changed; finish the current mutation before preparing another")
		return
	}
	writeJSON(w, 200, p)
}

func lifecycleAcknowledgementMatches(p *pendingMutation, data []byte) bool {
	var q lifecycleMutation
	var ack struct {
		lifecycleAuditQuery
		RunID string `json:"run_id"`
	}
	return jobConsoleObject(data, &ack) && json.Unmarshal(p.Request, &q) == nil && q.Command.ID == p.RequestID &&
		ack.RequestID == p.RequestID && ack.TenantID == q.TenantID && ack.RunID == q.RunID
}
