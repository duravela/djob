package server

import (
	"bytes"
	"encoding/json"
	"io"
	"mime"
	"net/http"

	"github.com/duravela/djob/pkg/db"
	jp "github.com/duravela/djob/pkg/proto/jobs/v1"
	djob "github.com/duravela/djob/sdk/go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"
)

type interactionRef struct {
	TenantID string `json:"tenant_id"`
	RunID    string `json:"run_id"`
}

// The Go struct decoder alone accepts duplicate keys and case aliases.
// Validate the JSON object before decoding into the closed control schema.
// All keys are lower-case ASCII. Only the resource list accepts an array.
func interactionObject(obj *structpb.Struct) bool {
	for k, v := range obj.Fields {
		for _, c := range k {
			if (c < 'a' || c > 'z') && c != '_' {
				return false
			}
		}
		switch x := v.Kind.(type) {
		case *structpb.Value_StructValue:
			if !interactionObject(x.StructValue) {
				return false
			}
		case *structpb.Value_ListValue:
			if k != "resources" {
				return false
			}
			for _, id := range x.ListValue.Values {
				if id.GetStringValue() == "" {
					return false
				}
			}
		case *structpb.Value_NullValue:
			return false
		}
	}
	return true
}

func (s *jobsServer) interactionRequest(w http.ResponseWriter, r *http.Request, body any, ref *interactionRef, role APIRole) (*apiCredential, error) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Vary", "Authorization")
	p, err := s.authenticate(r.Context())
	if err != nil {
		return nil, err
	}
	kind, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || kind != "application/json" || r.URL.RawQuery != "" {
		return nil, invalidHTTP("expected application/json without query parameters")
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxAPIRequestBytes))
	if err != nil {
		return nil, status.Error(codes.ResourceExhausted, "cannot read request within 128 KiB")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var obj structpb.Struct
	if (protojson.UnmarshalOptions{RecursionLimit: 12}).Unmarshal(data, &obj) != nil || !interactionObject(&obj) || dec.Decode(body) != nil || apiID(ref.RunID) != nil {
		return nil, invalidHTTP("expected one valid job request and a run_id")
	}
	ref.TenantID, err = jobScope(p, ref.TenantID, role, false, false, false, false)
	if err != nil {
		return nil, err
	}
	if s.backend == nil {
		return nil, status.Error(codes.Unavailable, "job storage is not ready")
	}
	return p, nil
}

func (s *jobsServer) jobControlHTTP(w http.ResponseWriter, r *http.Request) {
	var q struct {
		interactionRef
		Command json.RawMessage       `json:"command"`
		Change  djob.JobControlChange `json:"change"`
	}
	p, err := s.interactionRequest(w, r, &q, &q.interactionRef, APIWriter)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	if q.Change.OperatorCancel != nil && p.role != APIOperator {
		writeAPIError(w, status.Error(codes.PermissionDenied, "operator cancellation requires an operator"))
		return
	}
	var meta jp.Command
	if protojson.Unmarshal(q.Command, &meta) != nil {
		writeAPIError(w, invalidHTTP("invalid command metadata"))
		return
	}
	ref := &jp.Reference{Kind: jp.Kind_RUN, TenantId: q.TenantID, Id: q.RunID}
	op := &db.ControlJob{TenantID: q.TenantID, RunID: q.RunID, Actor: p.subject, Change: q.Change}
	ack, err := s.commitJobMutation(r.Context(), &meta, ref, &db.JobCommand{Control: op})
	if err != nil {
		writeAPIError(w, err)
		return
	}
	data, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(ack)
	if err != nil {
		writeAPIError(w, status.Error(codes.Internal, "cannot encode control receipt"))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(data)
}

func (s *jobsServer) jobInteractionHTTP(w http.ResponseWriter, r *http.Request) {
	var q interactionRef
	if _, err := s.interactionRequest(w, r, &q, &q, APIReader); err != nil {
		writeAPIError(w, err)
		return
	}
	rec, err := s.backend.GetJobRecord(db.JobRecordQuery{Kind: db.JobRunRecord, TenantID: q.TenantID, ID: q.RunID})
	if err != nil {
		writeAPIError(w, err)
		return
	}
	run := rec.Run
	if run == nil || run.ID != q.RunID || run.TenantID != q.TenantID {
		writeAPIError(w, status.Error(codes.Internal, "run does not match request"))
		return
	}
	out := djob.Interaction{TenantID: q.TenantID, RunID: q.RunID, Status: run.Status, Step: run.Step, ParentID: run.ParentID, Dependency: run.Dependency, Resources: run.Resources, OwnerPresent: run.OwnerID != ""}
	if run.Control != nil {
		out.Control = *run.Control
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}
