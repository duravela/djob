package server

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/duravela/djob/pkg/db"
	jp "github.com/duravela/djob/pkg/proto/jobs/v1"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func maintenanceRequest(id string, revision uint64, hold bool) *jp.MutationRequest {
	return &jp.MutationRequest{Command: genericMeta(id), Operation: &jp.MutationRequest_SetMaintenance{
		SetMaintenance: &jp.SetResourceMaintenance{ResourceId: "pool", ExpectedRevision: revision, Hold: proto.Bool(hold), Reason: "vendor maintenance window"},
	}}
}

func TestResourceMaintenanceRequiresExplicitIntentAndPlatformAuthority(t *testing.T) {
	platform := &apiCredential{subject: "platform", role: APIOperator}
	for _, hold := range []bool{false, true} {
		cmd, _, err := publicJobMutation(platform, maintenanceRequest("change", 1, hold))
		require.NoError(t, err)
		require.Equal(t, hold, cmd.RecoveryWork())
		require.Equal(t, !hold, (db.StateCommand{Job: cmd}).NeedsAdmission())
	}
	for _, role := range []APIRole{APIReader, APIWriter, APICallback, APIProducer, APIOperationHint, APIWorker, APIMonitor, APIOperator} {
		_, _, err := publicJobMutation(&apiCredential{subject: "tenant", role: role, tenantID: "alpha"}, maintenanceRequest("hold", 1, true))
		require.Equal(t, codes.PermissionDenied, status.Code(err), role)
	}
	for _, change := range []func(*jp.MutationRequest){
		func(q *jp.MutationRequest) { q.TenantId = "alpha" },
		func(q *jp.MutationRequest) { q.GetSetMaintenance().ResourceId = "" },
		func(q *jp.MutationRequest) { q.GetSetMaintenance().ExpectedRevision = 0 },
		func(q *jp.MutationRequest) { q.GetSetMaintenance().ExpectedRevision = math.MaxUint64 },
		func(q *jp.MutationRequest) { q.GetSetMaintenance().Hold = nil },
		func(q *jp.MutationRequest) { q.GetSetMaintenance().Reason = " " },
		func(q *jp.MutationRequest) { q.GetSetMaintenance().Reason = strings.Repeat("界", 1366) },
		func(q *jp.MutationRequest) { q.Operation = &jp.MutationRequest_SetMaintenance{} },
	} {
		q := maintenanceRequest("hold", 1, true)
		change(q)
		_, _, err := publicJobMutation(platform, q)
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	}
}

func TestResourcePoolMaintenanceAndPartialRecoveryAcrossTransports(t *testing.T) {
	cfg := apiTestConfig(t.TempDir())
	cfg.APIAuth = genericCredentials()
	cfg.JobMaintenance.PollInterval = time.Hour
	s := startAPI(t, cfg)
	c := genericClient(t, s)
	const operator = "ops/alice"
	base := time.Now().UTC().Add(-time.Minute)
	ref := &jp.Reference{Kind: jp.Kind_RESOURCE, Id: "pool"}
	get := func() *jp.Resource { return getGeneric(t, c, operator, ref).GetResource() }
	seed := func(id string, q *jp.MutationRequest) {
		t.Helper()
		q.Command = &jp.Command{RequestId: id, At: timestamppb.New(base)}
		mutateJob(t, c, operator, q)
	}
	seed("resource", &jp.MutationRequest{Operation: &jp.MutationRequest_PutResource{PutResource: &jp.PutResource{
		Spec: &jp.ResourceSpec{Id: "pool", Duplex: "none", Capacity: 2},
	}}})
	apply := func(id string, at time.Time, j db.JobCommand) {
		t.Helper()
		r, err := s.application.Store.ProposeStateCommand(context.Background(), db.StateCommand{RequestID: id, At: at, Job: &j})
		require.NoError(t, err)
		require.NoError(t, r.Err())
	}
	for i, tenant := range []string{"alpha", "beta"} {
		seed("tenant", &jp.MutationRequest{TenantId: tenant, Operation: &jp.MutationRequest_PutTenant{PutTenant: &jp.PutTenant{MaxRunning: 1}}})
		seed("grant", &jp.MutationRequest{TenantId: tenant, Operation: &jp.MutationRequest_PutGrant{PutGrant: &jp.PutGrant{ResourceId: "pool", Allowed: true}}})
		seed("binding", &jp.MutationRequest{TenantId: tenant, Operation: &jp.MutationRequest_PutBinding{PutBinding: &jp.PutBinding{Binding: &jp.Binding{Id: "driver", Driver: "test", DriverVersion: "1", Resources: []string{"pool"}}}}})
		seed("definition", &jp.MutationRequest{TenantId: tenant, Operation: &jp.MutationRequest_PutDefinition{PutDefinition: &jp.PutDefinition{Definition: &jp.Definition{Id: "job", Runtime: db.StepRuntime, Handler: "test", HandlerVersion: "1", BindingId: "driver"}}}})
		seed("launch", &jp.MutationRequest{TenantId: tenant, Operation: &jp.MutationRequest_Launch{Launch: &jp.Launch{DefinitionId: "job", DefinitionRevision: 1, RunId: "same"}}})
		owner := db.JobOwner{TenantID: tenant, RunID: "same", AttemptID: "attempt", OwnerID: "worker"}
		at := base.Add(time.Duration(i*3+1) * time.Second)
		lease := at.Add(time.Second)
		apply("claim/"+tenant, at, db.JobCommand{Claim: &db.ClaimJob{JobOwner: owner, LeaseUntil: lease}})
		apply("action/"+tenant, at, db.JobCommand{Advance: &db.AdvanceJob{JobOwner: owner, Kind: db.JobDoAction, Operation: "write"}})
		apply("expire/"+tenant, lease, db.JobCommand{Expire: &db.ExpireJob{JobOwner: owner, LeaseUntil: lease}})
	}
	hold := maintenanceRequest("hold", 1, true)
	_, err := c.Mutate(genericContext("alpha/operator"), hold)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = c.List(genericContext("alpha/operator"), &jp.ListRequest{Kind: jp.Kind_RESOURCE})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	code, body := genericHTTP(t, s, "/api/jobs/v1/mutate", genericToken(operator), hold, map[string]string{"Grpc-Metadata-Actor": "untrusted"})
	require.Equal(t, http.StatusOK, code, string(body))
	var held jp.MutationResponse
	require.NoError(t, protojson.Unmarshal(body, &held))
	require.Equal(t, "held", held.Status)
	require.EqualValues(t, 2, held.Revision)
	r := get()
	require.Equal(t, "blocked", r.State)
	require.Equal(t, operator, r.GetMaintenance().GetActor())
	require.Equal(t, hold.GetSetMaintenance().Reason, r.Maintenance.Reason)
	require.True(t, proto.Equal(hold.Command.At, r.Maintenance.At))
	require.Empty(t, r.OwnerTenantId)
	require.Len(t, r.Allocations, 2)
	for i, tenant := range []string{"alpha", "beta"} {
		a := r.Allocations[i]
		require.EqualValues(t, i+1, a.Epoch)
		require.Equal(t, tenant, a.OwnerTenantId)
		require.Equal(t, "blocked", a.State)
		require.Equal(t, "same", a.RunId)
		require.Equal(t, "attempt", a.AttemptId)
		require.Equal(t, "worker", a.OwnerId)
	}
	page, err := c.List(genericContext(operator), &jp.ListRequest{Kind: jp.Kind_RESOURCE})
	require.NoError(t, err)
	require.Len(t, page.Records, 1)
	require.True(t, proto.Equal(r, page.Records[0].GetResource()))
	_, err = c.Mutate(genericContext(operator), maintenanceRequest("stale", 1, false))
	require.Equal(t, codes.Aborted, status.Code(err))
	resolve := &jp.MutationRequest{Command: genericMeta("resolve-alpha"), Operation: &jp.MutationRequest_ResolveResource{
		ResolveResource: &jp.ResolveResource{ResourceId: "pool", ExpectedEpoch: 1, Reason: "verified alpha worker quiescent", Quiescent: true},
	}}
	ack := mutateJob(t, c, operator, resolve)
	require.Equal(t, "resolved", ack.Status)
	require.EqualValues(t, 1, ack.Epoch)
	partial := get()
	require.True(t, proto.Equal(r.Maintenance, partial.Maintenance))
	require.EqualValues(t, 2, partial.Epoch)
	require.Len(t, partial.Allocations, 1)
	require.True(t, proto.Equal(r.Allocations[1], partial.Allocations[0]))
	reopen := maintenanceRequest("reopen", 2, false)
	code, body = genericHTTP(t, s, "/api/jobs/v1/mutate", genericToken(operator), reopen, nil)
	require.Equal(t, http.StatusOK, code, string(body))
	var opened jp.MutationResponse
	require.NoError(t, protojson.Unmarshal(body, &opened))
	require.Equal(t, "reopened", opened.Status)
	require.EqualValues(t, 3, opened.Revision)
	require.True(t, proto.Equal(&held, mutateJob(t, c, operator, hold)))
	require.True(t, proto.Equal(ack, mutateJob(t, c, operator, resolve)))
	after := get()
	require.Nil(t, after.Maintenance)
	require.True(t, proto.Equal(reopen.Command.At, after.MaintenanceChangedAt))
	require.Equal(t, "blocked", after.State)
	require.Len(t, after.Allocations, 1)
	require.True(t, proto.Equal(r.Allocations[1], after.Allocations[0]))
	for i, op := range []string{"hold", "reopen", "resolve-alpha"} {
		auditRef := &jp.Reference{Kind: jp.Kind_RESOLUTION, Id: op}
		audit := getGeneric(t, c, operator, auditRef).GetResolution()
		require.Equal(t, operator, audit.Actor)
		require.Equal(t, "pool", audit.ResourceId)
		if i < 2 {
			require.Equal(t, op, audit.MaintenanceOperation)
			require.EqualValues(t, i+2, audit.ResourceRevision)
			require.Empty(t, audit.TenantId)
			require.False(t, audit.Quiescent)
		} else {
			require.Empty(t, audit.MaintenanceOperation)
			require.EqualValues(t, 1, audit.Epoch)
			require.Equal(t, "alpha", audit.TenantId)
			require.True(t, audit.Quiescent)
		}
		_, err := c.Get(genericContext("beta/operator"), &jp.GetRequest{Reference: auditRef})
		require.Equal(t, codes.NotFound, status.Code(err), "tenant observed platform record %s", op)
	}
}

type resourcePageBackend struct {
	JobsBackend
	entries []db.JobRecordEntry
}

func (b *resourcePageBackend) ListJobRecords(_ db.JobRecordQuery, after []byte, _ int) (db.JobRecordPage, error) {
	start := 0
	if len(after) != 0 {
		start = int(after[0])
	}
	return db.JobRecordPage{Entries: b.entries[start:]}, nil
}

func TestResourceListPaginatesLargePoolsWithoutSplittingAllocations(t *testing.T) {
	b := &resourcePageBackend{}
	// Legal UTF-8 bytes that occupy six bytes apiece in a JSON string.
	id := strings.Repeat("\x01", 256)
	for i := range maxAPIPageSize {
		r := &db.JobResource{
			Spec:  db.ResourceSpec{ID: fmt.Sprintf("pool-%02d", i), Capacity: db.MaxJobResourceCapacity, Duplex: "none"},
			Epoch: db.MaxJobResourceCapacity, State: db.ResourceOwned,
		}
		for j := range db.MaxJobResourceCapacity {
			r.Allocations = append(r.Allocations, db.JobResourceAllocation{
				Epoch: uint64(j + 1), State: db.ResourceOwned, TenantID: id, RunID: fmt.Sprintf("%s%02d", id[:254], j), OwnerID: id, AttemptID: id,
			})
		}
		b.entries = append(b.entries, db.JobRecordEntry{Record: db.JobRecord{Resource: r}, Cursor: []byte{byte(i + 1)}})
	}
	svc, err := NewJobsService(b, *genericCredentials())
	require.NoError(t, err)
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+genericToken("ops/alice")))
	q := &jp.ListRequest{Kind: jp.Kind_RESOURCE}
	seen := 0
	for {
		page, err := svc.List(ctx, q)
		require.NoError(t, err)
		require.NotEmpty(t, page.Records)
		data, err := (protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: true}).Marshal(page)
		require.NoError(t, err)
		require.Less(t, len(data), 8<<20)
		for _, record := range page.Records {
			require.Equal(t, fmt.Sprintf("pool-%02d", seen), record.Reference.Id)
			require.Len(t, record.GetResource().Allocations, db.MaxJobResourceCapacity)
			seen++
		}
		if page.NextPageToken == "" {
			break
		}
		q.PageToken = page.NextPageToken
	}
	require.Equal(t, maxAPIPageSize, seen)
}
