package cli_test

import (
	"reflect"
	"testing"
)

// Exercise the replicated gate through authenticated APIs and actual workers.
// The third job is in another tenant so no per-tenant worker limit can be
// responsible for its exclusion.
func TestCLIResourcePoolMaintenanceFailover(t *testing.T) {
	c := newCluster(t)
	i := c.leader(-1)
	const pool = "shared"
	c.mutate(i, "platform", "", "put_resource", object{"spec": object{"id": pool, "duplex": "none", "capacity": 2}})
	for _, tenant := range []string{"alpha", "beta"} {
		c.mutate(i, "platform", tenant, "put_tenant", object{"max_running": "2"})
		c.mutate(i, "platform", tenant, "put_grant", object{"resource_id": pool, "allowed": true})
	}
	c.mutate(i, "beta-writer", "", "put_definition", object{"definition": object{
		"id": "digest", "runtime": "steps/v1", "handler": "sha256", "handler_version": "1", "resources": []string{pool}, "input": encoded([]byte("payload")),
	}})
	read := func(member int) object {
		t.Helper()
		return c.request(member, "POST", "/api/jobs/v1/get", "platform", object{"reference": object{"kind": "RESOURCE", "id": pool}}, 200)["resource"].(map[string]any)
	}
	// Each Modbus conversation requires its own exclusive gateway and
	// one unit of the same upstream pool, in a single reservation.
	var gateways []*gateway
	for _, id := range []string{"one", "two"} {
		bus := newGateway(t, true)
		gateways = append(gateways, bus)
		c.channel(i, id, "modbus-rtu-tcp", bus.endpoint())
		c.mutate(i, "platform", "", "put_resource", object{"spec": object{"id": id, "channel_id": id, "duplex": "half", "capacity": 1}})
		c.mutate(i, "platform", "alpha", "put_grant", object{"resource_id": id, "allowed": true})
		op := object{"version": 1, "unit_id": 3, "function": "read_holding_registers", "address": 20, "quantity": 1}
		c.mutate(i, "platform", "alpha", "put_binding", object{"binding": object{
			"id": id, "driver": "modbus-rtu-tcp", "driver_version": "1", "resources": []string{pool, id},
			"config": encoded(object{"channel_id": id, "operations": []object{{"name": "request", "operation": op}}}),
		}})
		c.definition(i, "alpha", id, "request-reply", id, object{"correlation_key": "reply", "timeout_ns": 600000000000})
		c.launch(i, "alpha", id, id)
		bus.next(t).respond(t, false)
		c.awaitRun(i, "alpha", id, "waiting")
	}
	c.launch(i, "beta", "digest", "queued")
	c.awaitRun(i, "beta", "queued", "ready")
	if resource := read(i); resource["epoch"] != "2" || len(resource["allocations"].([]any)) != 2 {
		t.Fatalf("conversations did not retain both units: %v", resource)
	}
	hold := object{"command": c.meta(), "set_maintenance": object{"resource_id": pool, "hold": true, "reason": "planned maintenance", "expected_revision": "1"}}
	ack := c.request(i, "POST", "/api/jobs/v1/mutate", "platform", hold, 200)
	for _, id := range []string{"one", "two"} {
		c.mutate(i, "alpha-callback", "", "signal", object{"run_id": id, "event_id": "reply-" + id, "key": "reply", "data": encoded([]byte("ok"))})
		c.awaitRun(i, "alpha", id, "succeeded")
	}
	assertDrained := func(member int) {
		t.Helper()
		r := read(member)
		allocations, _ := r["allocations"].([]any)
		if r["maintenance"] == nil || r["epoch"] != "2" || len(allocations) != 0 || c.run(member, "beta", "queued")["status"] != "ready" {
			t.Fatalf("expected a drained, held pool and a queued job: %v", r)
		}
	}
	assertDrained(i)
	c.stop(i, true)
	next := c.leader(i)
	c.ready(next)
	assertDrained(next)
	if retry := c.request(next, "POST", "/api/jobs/v1/mutate", "platform", hold, 200); !reflect.DeepEqual(retry, ack) {
		t.Fatalf("hold receipt changed after leader failover: %v != %v", retry, ack)
	}
	c.mutate(next, "platform", "", "set_maintenance", object{"resource_id": pool, "hold": false, "expected_revision": "2", "reason": "window complete"})
	c.awaitRun(next, "beta", "queued", "succeeded")
	c.start(i)
	c.waitStarted(i)
	c.ready(i)
	for member := range c.members {
		c.awaitRun(member, "beta", "queued", "succeeded")
		r := read(member)
		if r["maintenance"] != nil || r["revision"] != "3" || r["epoch"] != "3" || r["state"] != "available" {
			t.Fatalf("member %d did not converge after reopen: %v", member, r)
		}
	}
	for _, bus := range gateways {
		bus.check(t, 1)
	}
}
