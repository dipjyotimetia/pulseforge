package run

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// A failover replacement joins halfway through the run. Its default arrival
// budget must cover the whole run's index space, since the arrivals already
// due are skipped from index 0: it then sends about half of its shard's
// arrivals, not almost none.
func TestLateJoinerSendsRemainingShare(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, budgetPlan(t, srv.URL, "constant:100/s", "4s"))
	now := time.Now()
	sum, err := Execute(context.Background(), Config{
		Plan:          plan,
		OutDir:        filepath.Join(t.TempDir(), "o"),
		AllowHosts:    []string{"127.0.0.1"},
		Executors:     16,
		ShardID:       0,
		ShardCount:    2,
		HardEnd:       4 * time.Second,
		StartUnixNano: now.Add(-2 * time.Second).UnixNano(),
		HardEndUnix:   now.Add(2 * time.Second).UnixNano(),
	})
	if err != nil {
		t.Fatal(err)
	}
	// The shard owns 200 arrivals over 4s; half the run is left.
	got := sum.Dispatched + uint64(sum.Misses)
	if got < 70 || got > 130 {
		t.Fatalf("late joiner scheduled %d arrivals, want about 100 (half of its shard's 200)", got)
	}
}

// H3: a run whose context is cancelled (SIGINT/SIGTERM) still writes its
// evidence, and is judged invalid instead of passing on part of its load.
func TestInterruptedRunIsInvalidWithEvidence(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, budgetPlan(t, srv.URL, "constant:50/s", "30s"))
	out := filepath.Join(t.TempDir(), "o")
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(300*time.Millisecond, cancel)
	sum, err := Execute(ctx, Config{Plan: plan, OutDir: out, AllowHosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	if sum.ExitCode != 2 || !sum.Report.Invalid {
		t.Fatalf("interrupted run exit %d invalid %v", sum.ExitCode, sum.Report.Invalid)
	}
	found := false
	for i := range sum.Report.Validity {
		if v := &sum.Report.Validity[i]; v.Signal == "run_interrupted" && !v.Passed {
			found = true
		}
	}
	if !found {
		t.Fatalf("no run_interrupted record: %+v", sum.Report.Validity)
	}
	if _, err := os.Stat(filepath.Join(out, "counters.pb")); err != nil {
		t.Fatalf("evidence not written: %v", err)
	}
}

// A fleet worker whose setup overran the start lead begins a little after
// the shared start. Its timeline is the fleet's, and the hard end is
// absolute, so every arrival its shard designs over the window is
// scheduled (sent late, with the lag measured) or counted as missed:
// none is dropped silently. Anchoring the timeline at "now" lost the
// last 400 ms of arrivals without a trace.
func TestSlowSetupWorkerAccountsForEveryArrival(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, budgetPlan(t, srv.URL, "constant:100/s", "2s"))
	late := 400 * time.Millisecond
	sum, err := Execute(context.Background(), Config{
		Plan:       plan,
		OutDir:     filepath.Join(t.TempDir(), "o"),
		AllowHosts: []string{"127.0.0.1"},
		Executors:  16,
		HardEnd:    2 * time.Second,
		AwaitStart: func(context.Context) (StartWindow, error) {
			// Setup is done; the shared start was late ago.
			start := time.Now().Add(-late)
			return StartWindow{StartUnixNano: start.UnixNano(), HardEndUnixNano: start.Add(2 * time.Second).UnixNano()}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	c := sum.Counters
	if got := c["scheduled"]; got < 199 || got > 201 {
		t.Fatalf("designed 200 arrivals, scheduled %d + past_end %d (missed %d)", c["scheduled"], c["past_end"], c["missed"])
	}
	if c["late_join_skipped_nano"] != 0 {
		t.Fatalf("a worker %s late skipped arrivals: %d ns", late, c["late_join_skipped_nano"])
	}
	// The backlog went out late, and the lag says so.
	if h := sum.Histograms["scheduler_lag_nano"]; h == nil || h.Max() < int64(late/2) {
		t.Fatalf("backlog lag not measured: %v", h)
	}
}
