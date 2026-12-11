package run

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/verdict"
)

// hangServer never answers until the test ends.
func hangServer(t *testing.T) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	release := make(chan struct{})
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(func() { close(release); srv.Close() })
	return srv, &hits
}

func planFor(t *testing.T, url, workload, extra string) *planv0.Plan {
	t.Helper()
	src := "name: fix\nseed: 1\nhardEnd: 2s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: s\n    workload: " + workload + "\n    overload: Drop\n    slots: 1\n" + extra + "    steps:\n" +
		"      - name: call\n        op: http\n        kind: get\n        url: " + url + "/\n      - end: true\n" +
		"metrics:\n  - {scenario: s, step: call, measure: latency_nano}\n  - {scenario: s, step: call, measure: service_nano}\n"
	return compileYAML(t, src)
}

func validity(rep verdict.Report, sig string) (float64, bool, bool) {
	for i := range rep.Validity {
		if v := &rep.Validity[i]; v.Signal == sig {
			return v.Observed, v.Passed, true
		}
	}
	return 0, false, false
}

// H1: a target that never answers must not pass. Constant 5/s for 2s
// against a hanging server, no step timeout.
func TestHangingTargetIsNotPass(t *testing.T) {
	if testing.Short() {
		t.Skip("timing test")
	}
	srv, hits := hangServer(t)
	sum, err := Execute(context.Background(), Config{
		Plan: planFor(t, srv.URL, "constant:5/s", ""), OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}, HardEnd: 2 * time.Second, GracefulStop: 300 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if sum.ExitCode == 0 {
		t.Fatalf("hanging target passed: %+v", sum.Report.Validity)
	}
	if sum.ExitCode != 2 {
		t.Fatalf("exit %d, want 2 (invalid)", sum.ExitCode)
	}
	if obs, passed, ok := validity(sum.Report, "interrupted_journey_rate"); !ok || passed || obs < 0.9 {
		t.Fatalf("interrupted_journey_rate %v passed=%v present=%v (hits %d)", obs, passed, ok, hits.Load())
	}
	if sum.Counters["started"] == 0 || sum.Interrupted != sum.Counters["started"] {
		t.Fatalf("started %d interrupted %d", sum.Counters["started"], sum.Interrupted)
	}
}

// H1 + H4: with a per-op default timeout below the graceful stop, ops time
// out as failures of the target, and their service time is the time they
// waited, not zero.
func TestDefaultOpTimeoutFailsHangingOps(t *testing.T) {
	if testing.Short() {
		t.Skip("timing test")
	}
	srv, _ := hangServer(t)
	const opTimeout = 200 * time.Millisecond
	sum, err := Execute(context.Background(), Config{
		Plan: planFor(t, srv.URL, "constant:5/s", ""), OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}, HardEnd: time.Second, OpTimeout: opTimeout, GracefulStop: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if sum.ExitCode == 0 || sum.Failed == 0 || sum.Interrupted != 0 {
		t.Fatalf("exit %d failed %d interrupted %d", sum.ExitCode, sum.Failed, sum.Interrupted)
	}
	if sum.Counters["ops.failed.timeout"] == 0 {
		t.Fatalf("no timeouts counted: %v", sum.Counters)
	}
	svc := sum.Histograms["s.call.service_nano"]
	if svc == nil || svc.TotalCount() == 0 {
		t.Fatal("no service time recorded for timed-out ops")
	}
	if p50 := time.Duration(svc.ValueAtPercentile(50)); p50 < opTimeout*8/10 {
		t.Fatalf("timed-out ops' service time p50 %s, want about the %s timeout", p50, opTimeout)
	}
	if lag := time.Duration(sum.Histograms["scheduler_lag_nano"].ValueAtPercentile(99)); lag > 100*time.Millisecond {
		t.Fatalf("timeouts leaked into scheduler lag: p99 %s", lag)
	}
}

// E2: journeys in flight at the end of the schedule get the graceful stop
// to finish; without it they are cut off.
func TestGracefulStopLetsJourneysFinish(t *testing.T) {
	if testing.Short() {
		t.Skip("timing test")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
	}))
	t.Cleanup(srv.Close)
	run := func(grace time.Duration) (Summary, time.Duration) {
		begin := time.Now()
		sum, err := Execute(context.Background(), Config{
			Plan: planFor(t, srv.URL, "constant:10/s", ""), OutDir: filepath.Join(t.TempDir(), "out"),
			AllowHosts: []string{"127.0.0.1"}, HardEnd: time.Second, GracefulStop: grace, Executors: 16,
		})
		if err != nil {
			t.Fatal(err)
		}
		return sum, time.Since(begin)
	}
	sum, took := run(5 * time.Second)
	if sum.Interrupted != 0 || sum.Completed == 0 {
		t.Fatalf("graceful: completed %d interrupted %d", sum.Completed, sum.Interrupted)
	}
	if took > 4*time.Second {
		t.Fatalf("run waited out the graceful stop (%s) though nothing was left in flight", took)
	}
	sum, _ = run(-1)
	if sum.Interrupted == 0 {
		t.Fatalf("no graceful stop: nothing interrupted (completed %d)", sum.Completed)
	}
}

// H1: arrivals still queued when the hard end passes never started; they
// are missed, not interrupted journeys.
func TestQueuedArrivalsAtHardEndAreMissed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	sum, err := Execute(context.Background(), Config{
		Plan: planFor(t, srv.URL, "constant:20/s", ""), OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}, HardEnd: 500 * time.Millisecond, GracefulStop: -1,
		Executors: 1, QueueCap: 64,
		Hold: func(ctx context.Context) { <-ctx.Done() },
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := sum.Counters["missed_arrival.hard_end"]; got == 0 {
		t.Fatalf("no queued arrival counted missed at the hard end: %v", sum.Counters)
	}
	if sum.Counters["started"] > 1 {
		t.Fatalf("%d journeys started on a dead context", sum.Counters["started"])
	}
	if sum.ExitCode != 2 {
		t.Fatalf("exit %d, want 2", sum.ExitCode)
	}
}

// E1: scheduler lag stops where the scheduler hands the arrival over; the
// wait for an executor is its own series.
func TestLagExcludesExecutorQueueWait(t *testing.T) {
	if testing.Short() {
		t.Skip("timing test")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	sum, err := Execute(context.Background(), Config{
		Plan: planFor(t, srv.URL, "constant:40/s", ""), OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}, HardEnd: time.Second, Executors: 1, QueueCap: 256,
		Hold:  func(context.Context) { time.Sleep(50 * time.Millisecond) },
		Gates: map[string]verdict.Gate{},
	})
	if err != nil {
		t.Fatal(err)
	}
	wait := sum.Histograms[queueWaitSeries]
	lag := sum.Histograms["scheduler_lag_nano"]
	if wait == nil || lag == nil {
		t.Fatalf("series missing: %v", keys(sum.Histograms))
	}
	if time.Duration(wait.Max()) < 200*time.Millisecond {
		t.Fatalf("queue wait max %s; the single slow executor should have backed up", time.Duration(wait.Max()))
	}
	if time.Duration(lag.ValueAtPercentile(50)) > 20*time.Millisecond {
		t.Fatalf("scheduler lag p50 %s includes the queue wait", time.Duration(lag.ValueAtPercentile(50)))
	}
}

// E1: under Queue, waiting for the in-flight ceiling is exported.
func TestQueueCeilingHitIsCounted(t *testing.T) {
	if testing.Short() {
		t.Skip("timing test")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { time.Sleep(60 * time.Millisecond) }))
	t.Cleanup(srv.Close)
	plan := planFor(t, srv.URL, "constant:40/s", "    inFlight: 1\n")
	plan.Scenarios[0].OverloadPolicy = "Queue"
	sum, err := Execute(context.Background(), Config{
		Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}, HardEnd: 500 * time.Millisecond, GracefulStop: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if sum.Counters["in_flight_ceiling_hit"] == 0 {
		t.Fatalf("Queue ceiling waits not exported: %v", sum.Counters)
	}
	if _, passed, _ := validity(sum.Report, "in_flight_ceiling_hit"); passed {
		t.Fatal("in_flight_ceiling_hit gate passed")
	}
}

// E3: an absolute plan hard end is a deadline, not a duration.
func TestAbsolutePlanHardEnd(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	plan := planFor(t, srv.URL, "constant:10/s", "")
	plan.Header.HardEndUnixNano = time.Now().Add(700 * time.Millisecond).UnixNano()
	begin := time.Now()
	sum, err := Execute(context.Background(), Config{
		Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"), AllowHosts: []string{"127.0.0.1"},
	})
	if err != nil {
		t.Fatalf("absolute hard end sized as a duration: %v", err)
	}
	if took := time.Since(begin); took > 5*time.Second {
		t.Fatalf("run took %s for a 700ms deadline", took)
	}
	if n := sum.Counters["scheduled"]; n == 0 || n > 10 {
		t.Fatalf("scheduled %d, want about 7", n)
	}
}

// Random think time for users: the run accepts think: MIN-MAX and finishes.
func TestUsersThinkRange(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	src := "name: fix\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: s\n    users: {count: 2, think: 50ms-150ms}\n    slots: 1\n    steps:\n" +
		"      - name: call\n        op: http\n        kind: get\n        url: " + srv.URL + "/\n      - pause: 10ms-20ms\n      - end: true\n"
	sum, err := Execute(context.Background(), Config{
		Plan: compileYAML(t, src), OutDir: filepath.Join(t.TempDir(), "out"), AllowHosts: []string{"127.0.0.1"}, HardEnd: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Two users, about 110ms per iteration over 1s: well under the 100
	// a zero think time would allow, and more than one each.
	if n := sum.Counters["vu_iterations"]; n < 4 || n > 40 {
		t.Fatalf("vu_iterations %d", n)
	}
	if !strings.Contains(compileYAML(t, src).GetScenarios()[0].GetWorkloadModel(), "think=50ms-150ms") {
		t.Fatal("think range not carried on the workload")
	}
}
