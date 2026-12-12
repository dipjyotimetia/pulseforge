package controller

import (
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The controller must not hand a slot over at the instant its holder's
// lease runs out: the holder only looks at its lease every
// leaseCheckEvery, and takes a moment to cancel its load, so for that long
// the old and the new worker would both send load to the target.
func TestSlotIsNotReassignedAtTheExpiryInstant(t *testing.T) {
	clk := newFakeClock()
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 2, StartLead: -1, LeaseTTL: 5 * time.Second, Now: clk.Now})
	f := &fleet{t: t, m: m}
	plan := testPlan("demo", int64(time.Minute), 1, 1)
	if err := m.Open(operator(), plan); err != nil {
		t.Fatal(err)
	}
	f.sum = digestOf(t, plan)
	a, err := f.register("a")
	if err != nil {
		t.Fatal(err)
	}
	b, err := f.register("b")
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Start(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	if up := f.upload("b", b.GetFencingToken(), fakeBundle{counters: map[string]uint64{"scheduled": 1}}); !up.GetAccepted() {
		t.Fatalf("b upload %+v", up)
	}
	// a goes silent. At its expiry instant it may still be sending load.
	clk.Advance(time.Unix(0, a.GetLeaseExpiryUnixNano()).Sub(clk.Now()))
	if _, err := f.register("c"); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("c at a's expiry instant: %v, want ResourceExhausted", err)
	}
	// a's own renewal is refused from the expiry on, so it stops.
	if _, err := m.Renew("a", a.GetFencingToken(), clk.Now()); err == nil {
		t.Fatal("a renewed its lease at the expiry instant")
	}
	// Once a has had time to notice and stop, the slot is handed over.
	clk.Advance(5 * time.Second)
	if _, err := f.register("c"); err != nil {
		t.Fatalf("c well after a's expiry: %v", err)
	}
}

// A worker treats its lease as gone while the clock offset it measured
// could still put the controller's expiry before now: the error of the
// estimate is half the round trip.
func TestWorkerLeaseAllowsForClockUncertainty(t *testing.T) {
	s := &workerSession{}
	base := time.Unix(1_800_000_000, 0)
	// One sample: offset zero, round trip 200ms, so up to 100ms either way.
	s.clock.observe(base.UnixNano(), base.Add(100*time.Millisecond).UnixNano(), base.Add(200*time.Millisecond).UnixNano())
	expiry := base.Add(10 * time.Second)
	s.setLease(expiry.UnixNano())
	if s.leaseExpired(expiry.Add(-150 * time.Millisecond)) {
		t.Fatal("lease expired 150ms early with 100ms uncertainty")
	}
	if !s.leaseExpired(expiry.Add(-50 * time.Millisecond)) {
		t.Fatal("lease still live 50ms before expiry with 100ms uncertainty")
	}
}
