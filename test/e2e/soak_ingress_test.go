package e2e_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"testing"
	"testing/synctest"
	"time"
)

func TestSoakMaintenanceIngress(t *testing.T) {
	const refusal = `{"code":8,"message":"job ingress limit reached; retry after one second"}`
	for _, tc := range []struct {
		name         string
		maintenance  bool
		header, body string
		budget       time.Duration
		wantCalls    int
	}{
		{"retry frozen maintenance", true, "1", refusal, 3 * time.Second, 2},
		{"ordinary workload", false, "1", refusal, 3 * time.Second, 1},
		{"missing hint", true, "", refusal, 3 * time.Second, 1},
		{"unrecognized hint", true, "2", refusal, 3 * time.Second, 1},
		{"quota", true, "1", `{"code":8,"message":"lifecycle_limit"}`, 3 * time.Second, 1},
		{"deadline", true, "1", refusal, 50 * time.Millisecond, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				var payloads [][]byte
				command := object{"request_id": "one", "at": start}
				report := mutationClientFixture(t, soakRoundTripFunc(func(req *http.Request) (*http.Response, error) {
					data, err := io.ReadAll(req.Body)
					if err != nil {
						return nil, err
					}
					payloads = append(payloads, data)
					if len(payloads) == 1 {
						command["request_id"] = "changed"
						resp := soakHTTPResponse(req, 429, []byte(tc.body))
						if tc.header != "" {
							resp.Header.Set("Retry-After", tc.header)
						}
						return resp, nil
					}
					return soakHTTPResponse(req, 200, []byte(`{"request_id":"one"}`)), nil
				}), tc.budget)
				code, ack, err := report.callSoakMutation(0, "writer", object{"command": command, "purge": object{"run_id": "completed"}}, tc.maintenance)
				if len(payloads) != tc.wantCalls || report.IngressRetries != tc.wantCalls-1 || report.MutationRetries != 0 || report.RetriedMutationCalls != 0 {
					t.Fatalf("calls=%d ingress=%d uncertain=%d", len(payloads), report.IngressRetries, report.MutationRetries)
				}
				if tc.budget < time.Second {
					if code != 429 || !errors.Is(err, context.DeadlineExceeded) {
						t.Fatalf("expected deadline during backoff, got %d %v", code, err)
					}
				} else if tc.wantCalls == 1 {
					if code != 429 || err != nil {
						t.Fatalf("expected original refusal, got %d %v", code, err)
					}
				} else if code != 200 || err != nil || ack["request_id"] != "one" || !bytes.Equal(payloads[0], payloads[1]) || time.Since(start) != time.Second {
					t.Fatalf("maintenance retry changed identity or timing: code=%d error=%v elapsed=%s", code, err, time.Since(start))
				}
			})
		})
	}
}
