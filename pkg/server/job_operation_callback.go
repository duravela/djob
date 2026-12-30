package server

import (
	"encoding/json"
	"net/http"

	"github.com/duravela/djob/pkg/db"
	jp "github.com/duravela/djob/pkg/proto/jobs/v1"
	"github.com/duravela/djob/sdk/go/handlers"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

func (s *jobsServer) jobOperationHintHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Vary", "Authorization")
	p, err := s.authenticate(r.Context())
	if err != nil {
		writeAPIError(w, err)
		return
	}
	if p.role != APIOperationHint {
		writeAPIError(w, status.Error(codes.PermissionDenied, "operation hint requires a tenant operation_hint credential"))
		return
	}
	var q struct {
		interactionRef
		Command       json.RawMessage `json:"command"`
		OperationID   string          `json:"operation_id"`
		EventID       string          `json:"event_id"`
		GrantRevision uint64          `json:"grant_revision,string"`
	}
	size, err := readJobJSON(w, r, &q)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	q.TenantID, err = jobScope(p, q.TenantID, APIOperationHint, false, false, false, false)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	var meta jp.Command
	if apiID(q.RunID) != nil || apiID(q.OperationID) != nil || apiID(q.EventID) != nil || q.GrantRevision == 0 ||
		protojson.Unmarshal(q.Command, &meta) != nil {
		writeAPIError(w, invalidHTTP("expected one scoped operation hint and command metadata"))
		return
	}
	done, err := s.admitJob(r.Context(), p, q.TenantID, size, false)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	defer done()
	ref := &jp.Reference{Kind: jp.Kind_EVENT, TenantId: q.TenantID, RunId: q.RunID, Id: handlers.OperationHintID(q.OperationID, q.EventID)}
	job := &db.JobCommand{OperationHint: &db.OperationHintJob{
		TenantID: q.TenantID, RunID: q.RunID, Actor: p.subject,
		OperationID: q.OperationID, GrantRevision: q.GrantRevision, EventID: q.EventID,
	}}
	ack, err := s.commitJobMutation(r.Context(), &meta, ref, job)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	data, err := (protojson.MarshalOptions{UseProtoNames: true}).Marshal(ack)
	if err != nil {
		writeAPIError(w, status.Error(codes.Internal, "cannot encode operation hint receipt"))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(data)
}
