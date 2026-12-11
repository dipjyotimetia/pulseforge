package accuracy_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/compiler"
	"github.com/dipjyotimetia/pulseforge/internal/engine/run"
)

// stallServer answers in about 2ms, except that every request arriving in
// [stallAt, stallAt+stall) is held until the stall ends, like a GC pause or
// a lock convoy in the target.
func stallServer(t *testing.T, stallAt, stall time.Duration) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var hits atomic.Int64
	var begin atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		now := time.Now().UnixNano()
		begin.CompareAndSwap(0, now)
		off := time.Duration(now - begin.Load())
		if off >= stallAt && off < stallAt+stall {
			time.Sleep(stallAt + stall - off)
			return
		}
		time.Sleep(2 * time.Millisecond)
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

func stallPlan(t *testing.T, url string, inFlight int) *planv0.Plan {
	t.Helper()
	src := "name: stall\nseed: 1\nhardEnd: 3s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: s\n    workload: constant:50/s\n    overload: Drop\n    slots: 1\n    inFlight: " + strconv.Itoa(inFlight) + "\n    steps:\n" +
		"      - name: call\n        op: http\n        kind: get\n        url: " + url + "/\n        timeout: 5s\n      - end: true\n" +
		"metrics:\n  - {scenario: s, step: call, measure: latency_nano}\n"
	p := filepath.Join(t.TempDir(), "plan.yaml")
	if err := os.WriteFile(p, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, diags, err := compiler.Compile([]string{p}, compiler.Options{})
	if err != nil {
		t.Fatalf("compile: %v %v", err, diags)
	}
	return plan
}

// E7: run.Execute against a target that stalls for 300ms in the middle of
// a 50/s run. An open-loop engine measures from each arrival's intended
// time, so the arrivals that met the stall report up to 300ms and the p99
// shows it (coordinated omission would hide it). With room in flight
// nothing is missed; with a ceiling below what the stall needs, the
// arrivals the target could not take are counted as missed and the run is
// invalid rather than quietly reporting a clean p99.
func TestEngineMeasuresTargetStall(t *testing.T) {
	if testing.Short() {
		t.Skip("timing test")
	}
	const stall = 300 * time.Millisecond

	srv, hits := stallServer(t, time.Second, stall)
	sum, err := run.Execute(context.Background(), run.Config{
		Plan: stallPlan(t, srv.URL, 64), OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}, Executors: 64,
	})
	if err != nil {
		t.Fatal(err)
	}
	h := sum.Histograms["s.call.latency_nano"]
	if h == nil {
		t.Fatal("no latency series")
	}
	// 50/s for 3s schedules 151 arrivals (t=0 included); about 15 meet the stall.
	if n := h.TotalCount(); n < 140 || n > 151 || int64(n) > hits.Load() {
		t.Fatalf("recorded %d, target saw %d", n, hits.Load())
	}
	if missed := sum.Counters["missed"]; missed != 0 {
		t.Fatalf("missed %d with room in flight", missed)
	}
	p99 := time.Duration(h.ValueAtPercentile(99))
	if p99 < stall*2/3 || p99 > stall+300*time.Millisecond {
		t.Fatalf("p99 %s for a %s stall", p99, stall)
	}
	if p50 := time.Duration(h.ValueAtPercentile(50)); p50 > 50*time.Millisecond {
		t.Fatalf("p50 %s: the stall leaked into the median", p50)
	}

	srv2, _ := stallServer(t, time.Second, stall)
	sum, err = run.Execute(context.Background(), run.Config{
		Plan: stallPlan(t, srv2.URL, 4), OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}, Executors: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Four in flight hold the stall's first four arrivals; the next ~11
	// due during the stall are dropped at the ceiling.
	if missed := sum.Counters["missed"]; missed < 5 || missed > 20 {
		t.Fatalf("missed %d with a ceiling of 4 through a %s stall", missed, stall)
	}
	if sum.ExitCode != 2 {
		t.Fatalf("exit %d: a run that dropped arrivals must be invalid", sum.ExitCode)
	}
}
