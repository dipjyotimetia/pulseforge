package run

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

// A run whose schedule is 1s long, with every journey done in a few ms,
// ends shortly after its schedule even when a slow scenario's next arrival
// lies far past the end: the scheduler must not sleep until that arrival
// (which would hold the run until hard end + graceful stop) just to count
// it past_end. It asserts on elapsed time only, not the exit code, since
// p99_scheduler_lag can fail on a loaded machine (e.g. under -race).
func TestRunEndsAtScheduleEndNotPastEndArrival(t *testing.T) {
	srv := latencyServer(t)
	src := "name: pastend\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: fast\n    workload: constant:20/s\n    overload: Drop\n    slots: 1\n    steps:\n" +
		"      - name: call\n        op: http\n        kind: get\n        url: " + srv.URL + "/fast\n      - end: true\n" +
		"  - name: slow\n    workload: constant:1/s\n    overload: Drop\n    slots: 1\n    steps:\n" +
		"      - name: call\n        op: http\n        kind: get\n        url: " + srv.URL + "/fast\n      - end: true\n"
	plan := compileYAML(t, src)
	// The compiler only accepts integer rates; the scheduler takes any
	// positive rate (the CLI's capacity mode and the scheduler tests use
	// fractional ones). 0.1/s puts index 1 at 10s.
	plan.Scenarios[1].WorkloadModel = "constant:0.1/s"
	t0 := time.Now()
	sum, err := Execute(context.Background(), Config{
		Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}, HardEnd: time.Second, GracefulStop: 5 * time.Second,
	})
	took := time.Since(t0)
	if err != nil {
		t.Fatal(err)
	}
	if took > 3*time.Second {
		t.Fatalf("1s schedule with nothing in flight took %s to end (exit %d, started %d)", took, sum.ExitCode, sum.Dispatched)
	}
}
