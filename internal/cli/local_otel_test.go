package cli_test

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
)

// `local --otel-endpoint` hands tracing to its worker processes: their
// spans reach the collector, and --otel-metrics=false keeps metrics off it.
func TestLocalSendsWorkerSpans(t *testing.T) {
	bin := buildTyphon(t)
	var mu sync.Mutex
	paths := map[string]int{}
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths[r.URL.Path]++
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()
	sawTraceparent := make(chan struct{}, 1)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("traceparent") != "" {
			select {
			case sawTraceparent <- struct{}{}:
			default:
			}
		}
	}))
	defer target.Close()
	dir := t.TempDir()
	scenario := filepath.Join(dir, "otel.yaml")
	src := "name: otel\nseed: 1\nhardEnd: 2s\nallowHosts: [\"127.0.0.1\"]\nscenarios:\n" +
		"  - name: ping\n    workload: constant:10/s\n    slots: 1\n    steps:\n" +
		"      - {name: get, op: http, kind: get, url: \"" + target.URL + "/\", timeout: 2s}\n      - end: true\n"
	if err := os.WriteFile(scenario, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	u, _ := url.Parse(collector.URL)
	c := exec.Command(bin, "local", "--processes", "2", "--quiet",
		"--gate", "missed_arrival_rate=off", "--gate", "p99_scheduler_lag=off", "--gate", "p99_queue_wait=off",
		"--otel-endpoint", u.Host, "--otel-insecure", "--otel-metrics=false",
		"--evidence-dir", filepath.Join(dir, "evidence"), scenario)
	if out, err := c.CombinedOutput(); err != nil {
		t.Fatalf("local: %v\n%s", err, out)
	}
	select {
	case <-sawTraceparent:
	default:
		t.Error("no request carried traceparent")
	}
	mu.Lock()
	defer mu.Unlock()
	if paths["/v1/traces"] == 0 {
		t.Errorf("no spans reached the collector: %v", paths)
	}
	if paths["/v1/metrics"] != 0 {
		t.Errorf("--otel-metrics=false still pushed metrics: %v", paths)
	}
}
