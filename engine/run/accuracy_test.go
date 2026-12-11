package run

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// The engine's reported latency matches a target with a known service
// time, and every scheduled arrival reaches the target exactly once.
func TestLatencyAccuracyAgainstKnownDelay(t *testing.T) {
	if testing.Short() {
		t.Skip("timing test")
	}
	const delay = 30 * time.Millisecond
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		time.Sleep(delay)
	}))
	t.Cleanup(srv.Close)
	src := "name: acc\nseed: 1\nhardEnd: 2s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: s\n    workload: constant:25/s\n    overload: Drop\n    slots: 1\n    inFlight: 16\n    steps:\n" +
		"      - name: call\n        op: http\n        kind: get\n        url: " + srv.URL + "/\n        timeout: 2s\n      - end: true\n" +
		"metrics:\n  - {scenario: s, step: call, measure: latency_nano}\n"
	sum, err := Execute(context.Background(), Config{
		Plan: compileYAML(t, src), OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}, Executors: 16,
	})
	if err != nil {
		t.Fatal(err)
	}
	h := sum.Histograms["s.call.latency_nano"]
	if h == nil {
		t.Fatalf("no latency series: %v", keys(sum.Histograms))
	}
	// 25/s for 2s schedules 50; the last one or two may be cut off by the
	// hard end on a slow machine, but nothing is recorded twice or lost.
	if got := h.TotalCount(); got < 48 || got > 50 || hits.Load() > 50 || got > hits.Load() {
		t.Fatalf("recorded %d, target saw %d, want about 50", got, hits.Load())
	}
	// The floor is the server's sleep; the ceiling allows a loaded CI
	// machine, but not a clock-domain error, which is off by seconds or
	// reads as zero.
	p50 := time.Duration(h.ValueAtPercentile(50))
	if p50 < delay || p50 > delay+40*time.Millisecond {
		t.Fatalf("p50 %s for a %s target", p50, delay)
	}
	if min := time.Duration(h.Min()); min < delay-time.Millisecond {
		t.Fatalf("min %s is below the target's %s service time", min, delay)
	}
}

func keys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
