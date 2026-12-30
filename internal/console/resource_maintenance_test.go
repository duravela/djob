package console

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	jp "github.com/duravela/djob/pkg/proto/jobs/v1"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func TestResourceMaintenanceReviewRejectsAmbiguousRequests(t *testing.T) {
	prepare := func(identity Identity, body any) int {
		t.Helper()
		identity.Subject = "maintenance/operator"
		b := newBrowserAs(t, identity, func(http.ResponseWriter, *http.Request) { t.Error("review submitted without commit") })
		return b.call(http.MethodPost, "mutations", body).Code
	}
	platform := Identity{Role: "operator"}
	maintenance := map[string]any{"resource_id": "pool", "expected_revision": "3", "hold": true, "reason": "scheduled service"}
	spec := map[string]any{"id": "pool", "duplex": "none", "capacity": 64}
	body := map[string]any{"set_maintenance": maintenance}
	put := map[string]any{"put_resource": map[string]any{"spec": spec}}
	for _, identity := range []Identity{{Role: "operator", TenantID: "alpha"}, {Role: "writer", TenantID: "alpha"}, {Role: "reader", TenantID: "alpha"}} {
		require.Equal(t, http.StatusForbidden, prepare(identity, body))
		require.Equal(t, http.StatusForbidden, prepare(identity, put))
	}
	require.Equal(t, http.StatusOK, prepare(platform, body))
	require.Equal(t, http.StatusOK, prepare(platform, put))
	body["tenant_id"] = "alpha"
	require.Equal(t, http.StatusBadRequest, prepare(platform, body))
	delete(body, "tenant_id")
	for _, tc := range []struct {
		field string
		value any
	}{
		{"resource_id", ""}, {"expected_revision", "0"}, {"expected_revision", "18446744073709551615"},
		{"hold", nil}, {"reason", "   "}, {"reason", strings.Repeat("界", 1366)},
	} {
		saved := maintenance[tc.field]
		maintenance[tc.field] = tc.value
		require.Equal(t, http.StatusBadRequest, prepare(platform, body), tc.field)
		maintenance[tc.field] = saved
	}
	delete(maintenance, "hold")
	require.Equal(t, http.StatusBadRequest, prepare(platform, body))
	for _, tc := range []struct {
		field string
		value any
	}{
		{"capacity", 0}, {"capacity", 65}, {"channel_id", "pool"}, {"duplex", "half"}, {"duplex", "full"},
	} {
		saved := spec[tc.field]
		spec[tc.field] = tc.value
		require.Equal(t, http.StatusBadRequest, prepare(platform, put), tc.field)
		spec[tc.field] = saved
	}
}

func TestResourceMaintenanceRetainedReviewBindsIntentAndRevision(t *testing.T) {
	for _, hold := range []bool{false, true} {
		want, opposite := "reopened", "held"
		if hold {
			want, opposite = opposite, want
		}
		t.Run(want, func(t *testing.T) {
			var sent [][]byte
			b := newBrowserAs(t, Identity{Subject: "maintenance/operator", Role: "operator"}, func(w http.ResponseWriter, r *http.Request) {
				raw, err := io.ReadAll(r.Body)
				require.NoError(t, err)
				sent = append(sent, raw)
				var q jp.MutationRequest
				require.NoError(t, protojson.Unmarshal(raw, &q))
				m := q.GetSetMaintenance()
				require.Equal(t, proto.Bool(hold), m.Hold)
				require.EqualValues(t, 9007199254740993, m.ExpectedRevision)
				ack := &jp.MutationResponse{RequestId: q.Command.RequestId, Reference: &jp.Reference{Kind: jp.Kind_RESOURCE, Id: "pool"}, Revision: m.ExpectedRevision + 1, Status: want}
				switch len(sent) {
				case 1:
					ack.Status = opposite
				case 2:
					ack.Revision--
				case 3:
					ack.Reference.TenantId = "alpha"
				case 4:
					ack.Reference.Id = "wrong"
				}
				data, err := protojson.Marshal(ack)
				require.NoError(t, err)
				_, _ = w.Write(data)
			})
			body := map[string]any{"set_maintenance": map[string]any{
				"resource_id": "pool", "expected_revision": "9007199254740993", "hold": hold, "reason": "scheduled service",
			}}
			reply := b.call(http.MethodPost, "mutations", body)
			require.Equal(t, http.StatusOK, reply.Code, reply.Body.String())
			var p pendingMutation
			require.NoError(t, json.Unmarshal(reply.Body.Bytes(), &p))
			require.Equal(t, "prepared", p.State)
			for range 4 {
				require.Equal(t, "uncertain", b.commit(p.RequestID).State)
			}
			require.Equal(t, "confirmed", b.commit(p.RequestID).State)
			require.Len(t, sent, 5)
			for _, data := range sent[1:] {
				require.Equal(t, sent[0], data)
			}
		})
	}
}

func TestPooledRecoveryReceiptBindsSelectedAllocation(t *testing.T) {
	q := &jp.MutationRequest{Operation: &jp.MutationRequest_ResolveResource{ResolveResource: &jp.ResolveResource{
		ResourceId: "pool", ExpectedEpoch: 5, Quiescent: true, Reason: "verified quiescence",
	}}}
	ack := &jp.MutationResponse{Reference: &jp.Reference{Kind: jp.Kind_RESOURCE, Id: "pool"}, Epoch: 5, Status: "resolved"}
	require.True(t, mutationAcknowledgementMatches(q, ack, Identity{Role: "operator"}))
	ack.Epoch = 7
	require.False(t, mutationAcknowledgementMatches(q, ack, Identity{Role: "operator"}))
}
