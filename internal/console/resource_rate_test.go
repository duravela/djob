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
)

func TestResourceRateReviewRequiresOperatorAndExplicitPolicy(t *testing.T) {
	platform := Identity{Role: "operator"}
	claim := map[string]any{"claim_interval_ns": "1000001", "claim_burst": 3, "action_interval_ns": "0", "action_burst": 0}
	rate := map[string]any{"resource_id": "pool", "expected_revision": "3", "policy": claim, "reason": "upstream budget"}
	body := map[string]any{"set_rate": rate}
	review := func(identity Identity) int {
		t.Helper()
		identity.Subject = "rate/operator"
		b := newBrowserAs(t, identity, func(http.ResponseWriter, *http.Request) { t.Error("review submitted without commit") })
		return b.call(http.MethodPost, "mutations", body).Code
	}
	for _, role := range []string{"operator", "writer", "reader"} {
		require.Equal(t, http.StatusForbidden, review(Identity{Role: role, TenantID: "alpha"}))
	}
	require.Equal(t, http.StatusOK, review(platform))
	for _, field := range []string{"claim_interval_ns", "claim_burst", "action_interval_ns", "action_burst"} {
		saved := claim[field]
		delete(claim, field)
		require.Equal(t, http.StatusBadRequest, review(platform), "omitted %s", field)
		claim[field] = saved
	}
	body["tenant_id"] = "alpha"
	require.Equal(t, http.StatusBadRequest, review(platform))
	delete(body, "tenant_id")
	for _, tc := range []struct {
		field string
		value any
	}{
		{"resource_id", ""}, {"expected_revision", "0"}, {"expected_revision", "18446744073709551615"},
		{"reason", "  "}, {"reason", strings.Repeat("界", 1366)},
		{"policy", nil}, {"policy", map[string]any{}},
		{"policy", map[string]any{"claim_interval_ns": "0", "claim_burst": 0}},
		{"policy", map[string]any{"claim_interval_ns": "1000000", "claim_burst": 1}},
		{"policy", map[string]any{"action_interval_ns": "1000000", "action_burst": 1}},
		{"policy", map[string]any{"claim_interval_ns": "999999", "claim_burst": 1, "action_interval_ns": "0", "action_burst": 0}},
		{"policy", map[string]any{"claim_interval_ns": "0", "claim_burst": 0, "action_interval_ns": "86400000000001", "action_burst": 1}},
		{"policy", map[string]any{"claim_interval_ns": "0", "claim_burst": 0, "action_interval_ns": "86400000000000", "action_burst": 10001}},
	} {
		saved := rate[tc.field]
		rate[tc.field] = tc.value
		require.Equal(t, http.StatusBadRequest, review(platform), "%s=%v", tc.field, tc.value)
		rate[tc.field] = saved
	}
}

func TestResourceRateRetainsExactRequestUntilMatchingConfirmation(t *testing.T) {
	var sent [][]byte
	b := newBrowserAs(t, Identity{Subject: "rate/operator", Role: "operator"}, func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		sent = append(sent, raw)
		var q jp.MutationRequest
		require.NoError(t, protojson.Unmarshal(raw, &q))
		rate := q.GetSetRate()
		require.EqualValues(t, 9007199254740993, rate.ExpectedRevision)
		require.True(t, rate.Policy.Explicit())
		ack := &jp.MutationResponse{RequestId: q.Command.RequestId, Reference: &jp.Reference{Kind: jp.Kind_RESOURCE, Id: "pool"}, Revision: rate.ExpectedRevision + 1, Status: "rate_cleared"}
		switch len(sent) {
		case 1:
			ack.Status = "rate_set"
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
	reply := b.call(http.MethodPost, "mutations", map[string]any{"set_rate": map[string]any{
		"resource_id": "pool", "expected_revision": "9007199254740993", "reason": "upstream budget removed",
		"policy": map[string]any{"claim_interval_ns": "0", "claim_burst": 0, "action_interval_ns": "0", "action_burst": 0},
	}})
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
}
