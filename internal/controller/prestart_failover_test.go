package controller

import (
	"testing"
	"time"
)

// A worker that registers and dies before Start never sent a single
// request, so handing its slot to a replacement is not a failover and must
// not trip the worker_failover gate (which exists because a lost worker's
// share of the load hit the target unmeasured; that cannot happen before
// Start). A worker pod restart while the fleet is still assembling leaves
// the run valid. A worker lost after Start still invalidates it.
func TestPreStartWorkerLossIsNotFailover(t *testing.T) {
	plan := thresholdPlan(float64(200 * time.Millisecond))
	f := newFleet(t, plan, 2)
	if _, err := f.register("a"); err != nil {
		t.Fatal(err)
	}
	// a dies before the run starts; its lease lapses.
	f.m.ExpireDue(time.Now().Add(time.Hour))
	rc, err := f.register("c") // replacement takes a's slot
	if err != nil {
		t.Fatal(err)
	}
	rb, err := f.register("b")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.m.Start(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	fast := fakeBundle{counters: map[string]uint64{"scheduled": 100}, latency: map[string]int64{"s.get.latency_nano": int64(time.Millisecond)}}
	if up := f.upload("b", rb.GetFencingToken(), fast); !up.GetAccepted() {
		t.Fatalf("b upload %+v", up)
	}
	if up := f.upload("c", rc.GetFencingToken(), fast); !up.GetAccepted() {
		t.Fatalf("c upload %+v", up)
	}
	if err := f.m.Finish(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	rep, _ := f.m.Report()
	if rep.ExitCode != 0 || hasFailed(rep.Validity, "worker_failover") {
		t.Fatalf("a worker lost before Start made the run invalid: exit %d, failovers %d, worker_failover failed=%v",
			rep.ExitCode, f.m.Progress(time.Now()).Failovers, hasFailed(rep.Validity, "worker_failover"))
	}
}
