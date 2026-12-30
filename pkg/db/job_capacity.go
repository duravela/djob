package db

import (
	"math"
	"slices"
	"time"
)

// CanClaim checks the resource-side admission gate. Grants, quotas, clocks
// and any linked channel must still be checked in the claim transaction.
// A blocked allocation consumes one unit, just like a live owner.
func (r *JobResource) CanClaim() bool {
	return r.hasCapacity() && r.Epoch < math.MaxUint64
}

// The state machine distinguishes contention from exhausted fencing epochs.
func (r *JobResource) hasCapacity() bool {
	if r.Maintenance != nil || r.Spec.Capacity == 0 || r.Spec.Capacity > MaxJobResourceCapacity {
		return false
	}
	if r.Spec.Capacity == 1 || len(r.Allocations) == 0 {
		return r.State == ResourceAvailable
	}
	return len(r.Allocations) < int(r.Spec.Capacity)
}

// Receipt excludes unrelated owners from durable mutation responses. The
// current allocation list is available through the resource read API.
func (r *JobResource) Receipt() *JobResource {
	out := *r
	out.Allocations = nil
	return &out
}

// Reservations returns a detached snapshot of all live and blocked units,
// ordered by increasing epoch. Exclusive resources keep their flat encoding.
func (r *JobResource) Reservations() []JobResourceAllocation {
	return slices.Clone(r.reservations())
}

func (r *JobResource) reservations() []JobResourceAllocation {
	if r.Spec.Capacity > 1 {
		return r.Allocations
	}
	if r.State == ResourceAvailable {
		return nil
	}
	return []JobResourceAllocation{{
		Epoch: r.Epoch, State: r.State, TenantID: r.TenantID, RunID: r.RunID,
		AttemptID: r.AttemptID, OwnerID: r.OwnerID, ChannelEpoch: r.ChannelEpoch,
		LeaseUntil: r.LeaseUntil, LastTransition: r.LastTransition,
	}}
}

func reservationIndex(slots []JobResourceAllocation, run *JobRun) int {
	return slices.IndexFunc(slots, func(a JobResourceAllocation) bool {
		return a.TenantID == run.TenantID && a.RunID == run.ID &&
			a.AttemptID == run.AttemptID && a.OwnerID == run.OwnerID
	})
}

// AllocationFor returns a snapshot for the exact run and owner incarnation.
// The pool's most recent epoch may belong to a different tenant.
func (r *JobResource) AllocationFor(run *JobRun) *JobResourceAllocation {
	slots := r.reservations()
	i := reservationIndex(slots, run)
	if i < 0 {
		return nil
	}
	a := slots[i]
	return &a
}

// Only claims advance Epoch. LastTransition is a high-water mark for new
// admissions and configuration. Existing owners use their own clocks so a
// peer's renewal cannot invalidate an in-flight completion or expiry.
func (r *JobResource) setReservations(slots []JobResourceAllocation, at time.Time) {
	r.LastTransition = later(r.LastTransition, at)
	if r.Spec.Capacity == 1 {
		a := JobResourceAllocation{State: ResourceAvailable}
		if len(slots) != 0 {
			a = slots[0]
		}
		r.State, r.TenantID, r.RunID = a.State, a.TenantID, a.RunID
		r.AttemptID, r.OwnerID, r.LeaseUntil = a.AttemptID, a.OwnerID, a.LeaseUntil
		return
	}
	r.Allocations = slots
	r.State = ResourceAvailable
	for _, a := range slots {
		if a.State == ResourceOwned || a.State == ResourceReserved {
			r.State = ResourceOwned
			break
		}
		r.State = ResourceBlocked
	}
}

func (r *JobResource) finishReservation(i int, at time.Time, release bool) {
	slots := r.reservations()
	if release {
		slots = slices.Delete(slots, i, i+1)
	} else {
		slots[i].State, slots[i].LastTransition = ResourceBlocked, at
	}
	r.setReservations(slots, at)
}
