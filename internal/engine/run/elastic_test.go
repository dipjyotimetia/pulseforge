package run

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

// Regression: the default pool was 256 executors for a scenario with no
// inFlight, so constant 1,500/s against a 300 ms target (450 journeys in
// flight) queued arrivals and was INVALID on p99_queue_wait. The elastic
// pool grows to the load and the run is valid.
func TestElasticPoolGrowsWithLoad(t *testing.T) {
	if testing.Short() {
		t.Skip("load test")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		time.Sleep(300 * time.Millisecond)
	}))
	defer srv.Close()
	plan := compileYAML(t, "name: elastic\nseed: 1\nhardEnd: 2s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: constant:1500/s\n    slots: 1\n    steps:\n"+
		"      - {name: get, op: http, kind: get, url: '"+srv.URL+"/', timeout: 5s}\n      - end: true\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}, NoProgress: true})
	if err != nil {
		t.Fatal(err)
	}
	if sum.ExecutorsPeak <= initialExecutors {
		t.Fatalf("pool peaked at %d executors, want it grown past %d for ~450 in flight", sum.ExecutorsPeak, initialExecutors)
	}
	if sum.Counters["missed"] != 0 {
		t.Fatalf("missed %d arrivals", sum.Counters["missed"])
	}
	if wait := sum.Histograms[queueWaitSeries]; wait != nil && wait.ValueAtQuantile(50) > int64(time.Millisecond) {
		t.Fatalf("median queue wait %s: arrivals waited for executors", time.Duration(wait.ValueAtQuantile(50)))
	}
}

// --executors still pins a fixed pool.
func TestFixedPoolDoesNotGrow(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		time.Sleep(50 * time.Millisecond)
	}))
	defer srv.Close()
	plan := compileYAML(t, "name: fixed\nseed: 1\nhardEnd: 500ms\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: constant:200/s\n    slots: 1\n    steps:\n"+
		"      - {name: get, op: http, kind: get, url: '"+srv.URL+"/', timeout: 5s}\n      - end: true\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}, NoProgress: true, Executors: 2})
	if err != nil {
		t.Fatal(err)
	}
	if sum.ExecutorsPeak != 2 {
		t.Fatalf("fixed pool of 2 peaked at %d", sum.ExecutorsPeak)
	}
}
