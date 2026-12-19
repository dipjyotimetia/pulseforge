package controller

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/canonical"
)

func lostPlan(workload string, hard time.Duration) *planv0.Plan {
	p := testPlan("demo", int64(hard), 1)
	p.Scenarios[0].WorkloadModel = workload
	p.Scenarios[0].OverloadPolicy = "Drop"
	return p
}

// newLostFleet is a fleet of n workers w0..w(n-1), registered and
// started on a fake clock, with a lost-share tolerance.
func newLostFleet(t *testing.T, plan *planv0.Plan, n int, tolerance float64) (*fleet, *fakeClock, map[string]uint64) {
	t.Helper()
	clk := newFakeClock()
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: n, StartLead: -1, Now: clk.Now, MaxLostShare: tolerance})
	if err := m.Open(operator(), plan); err != nil {
		t.Fatal(err)
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	f := &fleet{t: t, m: m, sum: sum}
	tokens := map[string]uint64{}
	for i := range n {
		id := fmt.Sprintf("w%d", i)
		r, err := f.register(id)
		if err != nil {
			t.Fatal(err)
		}
		tokens[id] = r.GetFencingToken()
	}
	if err := m.Start(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	return f, clk, tokens
}

func lostRecord(t *testing.T, f *fleet) (observed float64, passed, found bool) {
	t.Helper()
	rep, ok := f.m.Report()
	if !ok {
		t.Fatal("no report")
	}
	for i := range rep.Validity {
		v := &rep.Validity[i]
		if v.Signal == LostLoadShare {
			return v.Observed, v.Passed, true
		}
	}
	return 0, false, false
}

// One of ten equal workers never uploads: it owned a tenth of the load.
// Without a tolerance the fleet is invalid as before; with one the
// verdict judges the 10% against it and states it.
func TestLostShareMissingWorker(t *testing.T) {
	for _, tc := range []struct {
		tolerance float64
		invalid   bool
	}{{0, true}, {0.05, true}, {0.15, false}} {
		t.Run(fmt.Sprint(tc.tolerance), func(t *testing.T) {
			f, _, tokens := newLostFleet(t, lostPlan("constant:100/s", 100*time.Second), 10, tc.tolerance)
			for i := range 9 {
				id := fmt.Sprintf("w%d", i)
				if up := f.upload(id, tokens[id], fakeBundle{counters: map[string]uint64{"scheduled": 1000, "started": 1000, "ops.total": 1000}}); !up.GetAccepted() {
					t.Fatalf("%s upload %+v", id, up)
				}
			}
			if err := f.m.FinishPartial(operator(), "demo"); err != nil {
				t.Fatal(err)
			}
			rep, _ := f.m.Report()
			if rep.Invalid != tc.invalid {
				t.Fatalf("invalid=%t, want %t: %+v", rep.Invalid, tc.invalid, rep.Validity)
			}
			obs, passed, found := lostRecord(t, f)
			if !found || obs != 0.1 || passed == tc.invalid {
				t.Fatalf("lost_load_share %g passed=%t found=%t", obs, passed, found)
			}
			if tc.tolerance == 0 != hasFailed(rep.Validity, "missing_worker_evidence") {
				t.Fatalf("missing_worker_evidence with tolerance %g: %+v", tc.tolerance, rep.Validity)
			}
			raw, err := os.ReadFile(filepath.Join(f.m.MergedDir(), "fleet.json"))
			if err != nil {
				t.Fatal(err)
			}
			var doc struct {
				Lost *lossReport `json:"lost"`
			}
			if err := json.Unmarshal(raw, &doc); err != nil || doc.Lost == nil || doc.Lost.Share != 0.1 || len(doc.Lost.Windows) != 1 || doc.Lost.Windows[0].Reason != "missing" {
				t.Fatalf("fleet.json lost %s %v", raw, err)
			}
		})
	}
}

// A worker dies 20s into a 100s run and a replacement takes its slot
// over: the slot's first 20s have no evidence, 2% of a ten-worker fleet's
// load. The replacement's own late start is part of that window, so it
// does not fail late_worker_start_seconds as well.
func TestLostShareFailover(t *testing.T) {
	for _, tc := range []struct {
		tolerance float64
		invalid   bool
	}{{0, true}, {0.01, true}, {0.03, false}} {
		t.Run(fmt.Sprint(tc.tolerance), func(t *testing.T) {
			f, clk, tokens := newLostFleet(t, lostPlan("constant:100/s", 100*time.Second), 10, tc.tolerance)
			clk.Advance(20 * time.Second)
			// w9 died long enough ago that its lease is fenced.
			// The others kept heartbeating.
			f.m.mu.Lock()
			for id, l := range f.m.leases {
				l.expiry = clk.Now().Add(time.Minute)
				if id == "w9" {
					l.expiry = clk.Now().Add(-time.Minute)
				}
			}
			f.m.mu.Unlock()
			r, err := f.register("spare")
			if err != nil {
				t.Fatalf("replacement: %v", err)
			}
			for i := range 9 {
				id := fmt.Sprintf("w%d", i)
				f.upload(id, tokens[id], fakeBundle{counters: map[string]uint64{"scheduled": 1000}})
			}
			if up := f.upload("spare", r.GetFencingToken(), fakeBundle{counters: map[string]uint64{"scheduled": 800, "late_join_skipped_nano": uint64(20 * time.Second)}}); !up.GetAccepted() {
				t.Fatalf("spare upload %+v", up)
			}
			if err := f.m.Finish(operator(), "demo"); err != nil {
				t.Fatal(err)
			}
			rep, _ := f.m.Report()
			if rep.Invalid != tc.invalid {
				t.Fatalf("invalid=%t, want %t: %+v", rep.Invalid, tc.invalid, rep.Validity)
			}
			obs, _, found := lostRecord(t, f)
			if !found || obs != 0.02 {
				t.Fatalf("lost_load_share %g found=%t: %+v", obs, found, rep.Validity)
			}
			if tc.tolerance > 0 && (hasFailed(rep.Validity, "late_worker_start_seconds") || hasFailed(rep.Validity, "worker_failover")) {
				t.Fatalf("tolerated failover still failed a gate: %+v", rep.Validity)
			}
			if tc.tolerance == 0 && !hasFailed(rep.Validity, "worker_failover") {
				t.Fatalf("no tolerance: want worker_failover: %+v", rep.Validity)
			}
		})
	}
}

// A share that cannot be computed counts as all lost.
func TestLostShareUnknownWorkloadFailsClosed(t *testing.T) {
	in := &lossInput{maxShare: 0.5, windows: []lostWindow{{binding: wholePlan(), to: time.Second}}, wholePlan: true}
	worst, _ := lostShares(testPlan("demo", int64(time.Minute), 1), time.Minute, in)
	if worst != 1 {
		t.Fatalf("worst %g", worst)
	}
}

// Closed-loop users: a slot owns its share of the users.
func TestLostShareClosedLoop(t *testing.T) {
	plan := lostPlan("vus:9", 60*time.Second)
	b, err := planSlots(3, plan, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	in := &lossInput{windows: []lostWindow{{binding: b[2], from: 30 * time.Second, to: time.Minute}}}
	worst, _ := lostShares(plan, time.Minute, in)
	if d := worst - 1.0/6; d > 1e-9 || d < -1e-9 {
		t.Fatalf("worst %g, want 1/6", worst)
	}
}
