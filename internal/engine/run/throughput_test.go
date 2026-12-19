package run

import (
	"context"
	"path/filepath"
	"testing"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
)

func TestDefaultExecutors(t *testing.T) {
	plan := &planv0.Plan{Scenarios: []*planv0.Scenario{
		{InFlightCeiling: 10}, {InFlightCeiling: 0}, {InFlightCeiling: 5},
	}}
	if got := ExecutorCeiling(plan, nil); got != 10+memoryExecutorLimit()+5 {
		t.Fatalf("all scenarios: %d", got)
	}
	if got := DefaultExecutors(plan, nil); got != initialExecutors {
		t.Fatalf("initial pool: %d", got)
	}
	if got := ExecutorCeiling(plan, []uint32{0, 2}); got != 15 {
		t.Fatalf("listed scenarios: %d", got)
	}
	if got := DefaultExecutors(plan, []uint32{0, 2}); got != 15 {
		t.Fatalf("listed scenarios start: %d", got)
	}
	if got := ExecutorCeiling(&planv0.Plan{}, nil); got != 1 {
		t.Fatalf("empty plan: %d", got)
	}
	// No 4,096 cap: a scenario's own ceiling is the limit.
	big := &planv0.Plan{Scenarios: []*planv0.Scenario{{InFlightCeiling: 50_000}}}
	if got := ExecutorCeiling(big, nil); got != 50_000 {
		t.Fatalf("ceiling: %d", got)
	}
}

// At 100/s against a 60ms target a single serial executor can finish at most
// ~16 journeys a second. With the default pool every arrival is served on
// time, and journeys the hard end cuts off are interrupted, not failed.
func TestJourneysRunConcurrently(t *testing.T) {
	srv := latencyServer(t)
	plan := compileYAML(t, "name: conc\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: constant:100/s\n    overload: Drop\n    slots: 1\n    inFlight: 64\n    steps:\n"+
		"      - name: get\n        op: http\n        kind: get\n        url: "+srv.URL+"/slow\n        timeout: 2s\n"+
		"      - end: true\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	if sum.Failed != 0 {
		t.Fatalf("failed %d journeys (interrupted %d)", sum.Failed, sum.Interrupted)
	}
	if sum.Dispatched < 80 {
		t.Fatalf("dispatched %d, want about 100", sum.Dispatched)
	}
	if sum.Misses > 5 {
		t.Fatalf("missed %d arrivals with a concurrent pool", sum.Misses)
	}
}
