package run

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestStagesProfileRuns(t *testing.T) {
	srv := latencyServer(t)
	plan := compileYAML(t, "name: stages\nseed: 1\nhardEnd: 3s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    startRate: 0/s\n    stages:\n"+
		"      - duration: 500ms\n        target: 100/s\n"+
		"      - duration: 500ms\n        target: 100/s\n"+
		"    slots: 1\n    inFlight: 32\n    steps:\n"+
		"      - name: get\n        op: http\n        kind: get\n        url: "+srv.URL+"/fast\n        timeout: 2s\n"+
		"      - end: true\n")
	if got := plan.GetScenarios()[0].GetWorkloadModel(); got != "stages:0/s,500ms:100/s,500ms:100/s" {
		t.Fatalf("workload %q", got)
	}
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	// 25 arrivals on the ramp plus 50 on the hold. The run ends when the
	// profile is spent, before the hard end.
	if sum.Dispatched != 75 {
		t.Fatalf("dispatched %d, want 75", sum.Dispatched)
	}
	if sum.Failed != 0 || sum.Misses != 0 {
		t.Fatalf("failed %d missed %d", sum.Failed, sum.Misses)
	}
}

func TestVirtualUsersLoopUntilHardEnd(t *testing.T) {
	srv := latencyServer(t)
	plan := compileYAML(t, "name: vus\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: vus:4,think=20ms\n    slots: 1\n    steps:\n"+
		"      - name: get\n        op: http\n        kind: get\n        url: "+srv.URL+"/slow\n        timeout: 2s\n"+
		"      - end: true\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	// Each user does one 60ms request plus 20ms think per iteration, so 4
	// users manage about 50 iterations in 1s. Closed-loop users never miss.
	if sum.Failed != 0 || sum.ExitCode != 0 {
		t.Fatalf("exit %d failed %d", sum.ExitCode, sum.Failed)
	}
	if sum.Misses != 0 {
		t.Fatalf("missed %d", sum.Misses)
	}
	if sum.Completed < 30 || sum.Completed > 60 {
		t.Fatalf("completed %d iterations, want about 50", sum.Completed)
	}
}

// Ramped closed-loop users: a JMeter-style ramp-up and k6-style user stages
// both give about half the user-seconds of 4 users held for the whole run,
// so about half the iterations.
func TestVirtualUsersRamp(t *testing.T) {
	srv := latencyServer(t)
	for name, users := range map[string]string{
		"rampUp": "    users: {count: 4, rampUp: 1s, think: 20ms}\n",
		"stages": "    users:\n      start: 0\n      think: 20ms\n      stages:\n        - {duration: 500ms, target: 4}\n        - {duration: 500ms, target: 0}\n",
	} {
		t.Run(name, func(t *testing.T) {
			plan := compileYAML(t, "name: vus\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
				"  - name: s\n"+users+"    slots: 1\n    steps:\n"+
				"      - name: get\n        op: http\n        kind: get\n        url: "+srv.URL+"/slow\n        timeout: 2s\n"+
				"      - end: true\n")
			sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"),
				AllowHosts: []string{"127.0.0.1"}})
			if err != nil {
				t.Fatal(err)
			}
			if sum.Failed != 0 || sum.ExitCode != 0 || sum.Misses != 0 {
				t.Fatalf("exit %d failed %d missed %d", sum.ExitCode, sum.Failed, sum.Misses)
			}
			// 2 user-seconds at 80ms per iteration is about 25.
			if sum.Completed < 10 || sum.Completed > 38 {
				t.Fatalf("completed %d iterations, want about 25", sum.Completed)
			}
		})
	}
}

// A closed-loop user whose unique data ran out stops: it records the one
// journey that found no row as data_exhausted instead of failing again on
// every loop (hot, with no think time) until the hard end.
func TestVirtualUsersStopWhenDataRunsOut(t *testing.T) {
	srv := latencyServer(t)
	plan := compileYAML(t, "name: vus\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\n"+
		"dataSources:\n  - {location: \"range:1-10\", format: generator, selection: unique}\n"+
		"scenarios:\n"+
		"  - name: s\n    workload: vus:3\n    slots: 1\n    steps:\n"+
		"      - name: get\n        op: http\n        kind: get\n        url: "+srv.URL+"/fast\n        timeout: 2s\n"+
		"      - end: true\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	// Ten rows make ten journeys; each of the 3 users then fails once.
	if sum.Completed != 10 || sum.Failed != 3 {
		t.Fatalf("completed %d failed %d, want 10 and 3", sum.Completed, sum.Failed)
	}
}

// Closed-loop users skip iterations while the run is paused. They used to
// skip them without a trace, so a paused vus run looked like a full one;
// the time they spent paused is now counted as vu_paused_nano.
func TestVirtualUsersCountPausedTime(t *testing.T) {
	srv := latencyServer(t)
	plan := compileYAML(t, "name: vus\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: vus:2,think=10ms\n    slots: 1\n    steps:\n"+
		"      - name: get\n        op: http\n        kind: get\n        url: "+srv.URL+"/fast\n        timeout: 2s\n"+
		"      - end: true\n")
	t0 := time.Now()
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"},
		Pause:      func() bool { return time.Since(t0) < 500*time.Millisecond },
	})
	if err != nil {
		t.Fatal(err)
	}
	// Two users paused for about half a second each.
	if got := time.Duration(sum.Counters["vu_paused_nano"]); got < 400*time.Millisecond {
		t.Fatalf("vu_paused_nano %s, want about 1s (2 users x 0.5s)", got)
	}
}

// Each capped user runs its iterations and stops; the run ends once every
// user is done, long before the hard end.
func TestVirtualUsersStopAfterIterations(t *testing.T) {
	srv := latencyServer(t)
	plan := compileYAML(t, "name: vus\nseed: 1\nhardEnd: 30s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    users: {count: 4, iterations: 3}\n    slots: 1\n    steps:\n"+
		"      - name: get\n        op: http\n        kind: get\n        url: "+srv.URL+"/fast\n        timeout: 2s\n"+
		"      - end: true\n")
	t0 := time.Now()
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}})
	took := time.Since(t0)
	if err != nil {
		t.Fatal(err)
	}
	if sum.Completed != 12 || sum.Counters["vu_iterations"] != 12 || sum.Counters["vu_iterations_planned"] != 12 {
		t.Fatalf("completed %d, counters %v", sum.Completed, sum.Counters)
	}
	if _, ok := sum.Counters["vu_iterations_not_run"]; ok {
		t.Fatalf("every iteration ran, yet not_run = %d", sum.Counters["vu_iterations_not_run"])
	}
	if took > 10*time.Second {
		t.Fatalf("the run took %s; it should end when the users are done", took)
	}
}

// A hard end before the users finish leaves the rest counted as not run.
func TestVirtualUsersIterationsCutByHardEnd(t *testing.T) {
	srv := latencyServer(t)
	plan := compileYAML(t, "name: vus\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    users: {count: 4, iterations: 1000}\n    slots: 1\n    steps:\n"+
		"      - name: get\n        op: http\n        kind: get\n        url: "+srv.URL+"/slow\n        timeout: 2s\n"+
		"      - end: true\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	c := sum.Counters
	if c["vu_iterations_planned"] != 4000 || c["vu_iterations_not_run"] == 0 || c["vu_iterations"]+c["vu_iterations_not_run"] != 4000 {
		t.Fatalf("counters %v", c)
	}
}

// Each shard caps its own users, so two shards of 4 users with 2
// iterations each run 8 journeys between them and plan 8.
func TestVUShardsSplitIterations(t *testing.T) {
	srv := latencyServer(t)
	plan := compileYAML(t, "name: vus\nseed: 1\nhardEnd: 10s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    users: {count: 4, iterations: 2}\n    slots: 1\n    steps:\n"+
		"      - name: get\n        op: http\n        kind: get\n        url: "+srv.URL+"/fast\n        timeout: 2s\n"+
		"      - end: true\n")
	var done, planned uint64
	for id := range uint32(2) {
		sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"),
			AllowHosts: []string{"127.0.0.1"}, ShardID: id, ShardCount: 2})
		if err != nil {
			t.Fatal(err)
		}
		done += sum.Counters["vu_iterations"]
		planned += sum.Counters["vu_iterations_planned"]
	}
	if done != 8 || planned != 8 {
		t.Fatalf("shards ran %d of %d planned, want 8 of 8", done, planned)
	}
}

// Uncapped users in the same plan must not offset the capped users'
// shortfall: not_run is counted per capped user.
func TestCappedAndUncappedUsersCountedApart(t *testing.T) {
	srv := latencyServer(t)
	plan := compileYAML(t, "name: vus\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: capped\n    users: {count: 2, iterations: 50, think: 400ms}\n    slots: 1\n    steps:\n"+
		"      - name: get\n        op: http\n        kind: get\n        url: "+srv.URL+"/fast\n        timeout: 2s\n"+
		"      - end: true\n"+
		"  - name: free\n    users: {count: 2}\n    slots: 1\n    steps:\n"+
		"      - name: get\n        op: http\n        kind: get\n        url: "+srv.URL+"/fast\n        timeout: 2s\n"+
		"      - end: true\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	c := sum.Counters
	// Each capped user starts about 3 iterations in 1s (one per 400ms), so
	// at least 90 of the 100 are never started, however many the free
	// users ran.
	if c["vu_iterations_planned"] != 100 || c["vu_iterations_not_run"] < 90 || c["vu_iterations_not_run"] > 100 {
		t.Fatalf("counters %v", c)
	}
	if c["vu_iterations"] < 100 {
		t.Fatalf("the free users should run far more than 100 iterations: %v", c)
	}
}
