package cli_test

import (
	"reflect"
	"strconv"
	"testing"
	"time"
)

// Exercise three controllers and a single cluster-wide rate budget. Both
// alpha jobs have released their allocations before beta requests a claim.
func TestCLIResourceRateBurstFailover(t *testing.T) {
	c := newCluster(t)
	c.pollTimeout = 30 * time.Second
	i := c.leader(-1)
	const pool = "exports"
	const interval = 10 * time.Second
	c.mutate(i, "platform", "", "put_resource", object{"spec": object{"id": pool, "duplex": "none", "capacity": 3}})
	for _, tenant := range []string{"alpha", "beta"} {
		c.mutate(i, "platform", tenant, "put_tenant", object{"max_running": "2"})
		c.mutate(i, "platform", tenant, "put_grant", object{"resource_id": pool, "allowed": true})
		c.mutate(i, tenant+"-writer", "", "put_definition", object{"definition": object{
			"id": "digest", "runtime": "steps/v1", "handler": "sha256", "handler_version": "1",
			"resources": []string{pool}, "input": encoded([]byte("payload")),
		}})
	}
	set := object{"command": c.meta(), "set_rate": object{
		"resource_id": pool, "expected_revision": "1", "reason": "shared account budget",
		"policy": object{
			"claim_interval_ns": strconv.FormatInt(int64(interval), 10), "claim_burst": 2,
			"action_interval_ns": "0", "action_burst": 0,
		},
	}}
	ack := c.request(i, "POST", "/api/jobs/v1/mutate", "platform", set, 200)
	// Replacing only the action lane must not silently erase the claim limit.
	c.request(i, "POST", "/api/jobs/v1/mutate", "platform", object{"command": c.meta(), "set_rate": object{
		"resource_id": pool, "expected_revision": "2", "reason": "incomplete update",
		"policy": object{"action_interval_ns": "1000000", "action_burst": 1},
	}}, 400)
	resource := func(member int) object {
		t.Helper()
		return c.request(member, "POST", "/api/jobs/v1/get", "platform", object{"reference": object{"kind": "RESOURCE", "id": pool}}, 200)["resource"].(map[string]any)
	}
	stamp := func(value any) time.Time {
		t.Helper()
		s, _ := value.(string)
		at, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			t.Fatalf("invalid timestamp %v: %v", value, err)
		}
		return at
	}

	c.launch(i, "alpha", "digest", "one")
	c.awaitRun(i, "alpha", "one", "succeeded")
	first := stamp(resource(i)["claim_next_at"])
	c.launch((i+1)%3, "alpha", "digest", "two")
	c.awaitRun(i, "alpha", "two", "succeeded")
	depleted := resource(i)
	retryAt := stamp(depleted["claim_next_at"])
	if depleted["epoch"] != "2" || depleted["state"] != "available" || !retryAt.Equal(first.Add(interval)) {
		t.Fatalf("expected a free pool with both burst credits spent, first debit %v: %v", first, depleted)
	}
	other := (i + 2) % 3
	c.launch(other, "beta", "digest", "queued")
	c.ready(other)
	if run := c.run(other, "beta", "queued"); run["status"] != "ready" || !stamp(run["created_at"]).Before(retryAt) {
		t.Fatalf("expected beta queued before %v: %v", retryAt, run)
	}

	c.stop(i, true)
	next := c.leader(i)
	c.ready(next)
	if retry := c.request(next, "POST", "/api/jobs/v1/mutate", "platform", set, 200); !reflect.DeepEqual(retry, ack) {
		t.Fatalf("rate receipt changed after leader failover: %v != %v", retry, ack)
	}
	// Compare durable timestamps, independent of how long the election took.
	// No manual retry or second launch should be necessary to release beta.
	run := c.awaitRun(next, "beta", "queued", "succeeded")
	attempt := c.request(next, "POST", "/api/jobs/v1/get", "beta-reader", object{"reference": object{
		"kind": "ATTEMPT", "run_id": "queued", "id": run["last_attempt_id"],
	}}, 200)["attempt"].(map[string]any)
	if run["attempt_count"] != "1" || stamp(attempt["started_at"]).Before(retryAt) {
		t.Fatalf("expected one beta claim at or after %v: run %v, attempt %v", retryAt, run, attempt)
	}
	c.start(i)
	c.waitStarted(i)
	c.ready(i)
	for member := range c.members {
		c.awaitRun(member, "beta", "queued", "succeeded")
		r := resource(member)
		if r["epoch"] != "3" || r["revision"] != "2" || r["state"] != "available" ||
			!reflect.DeepEqual(r["rate"], depleted["rate"]) || stamp(r["claim_next_at"]).Before(retryAt.Add(interval)) {
			t.Fatalf("member %d did not retain the policy and third debit: %v", member, r)
		}
	}
}
