package cli_test

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	"github.com/dipjyotimetia/pulseforge/internal/cli"
	"github.com/dipjyotimetia/pulseforge/internal/engine/bundle"
	"github.com/dipjyotimetia/pulseforge/internal/evidence"
	"github.com/dipjyotimetia/pulseforge/internal/history"
)

// With 40 requests a single OS scheduling pause can change p99. Use
// independently sealed bundles with known timings to test the CLI limits.
func TestCompareFlagsRegressionsOnly(t *testing.T) {
	dir := t.TempDir()
	write := func(name string, latency time.Duration) string {
		t.Helper()
		h := evidence.NewLatencyHistogram()
		for range 40 {
			if err := h.RecordValue(int64(latency)); err != nil {
				t.Fatal(err)
			}
		}
		out := filepath.Join(dir, name)
		if err := bundle.Write(out, bundle.Files{
			RunID: name, StartUnixNano: 1, EndUnixNano: 1 + int64(time.Second),
			Counters:   map[string]uint64{"ops.total": 40},
			Histograms: map[string]*hdr.Histogram{"s.get.latency_nano": h},
		}); err != nil {
			t.Fatal(err)
		}
		return out
	}
	a := write("baseline", 2*time.Millisecond)
	b := write("small", 5*time.Millisecond)
	c := write("slow", 60*time.Millisecond)
	for _, tc := range []struct {
		candidate string
		want      int
	}{{b, 0}, {c, 1}} {
		if code := cli.Execute([]string{"compare", a, tc.candidate, "--min-delta", "20ms"}); code != tc.want {
			t.Errorf("compare %s: exit %d, want %d", tc.candidate, code, tc.want)
		}
	}
}

// Keep real server, evidence and history integration coverage separate.
func TestCompareLiveRunHistory(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	plan := filepath.Join(dir, "p.yaml")
	src := "name: cmp\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n  - name: s\n    workload: constant:40/s\n    overload: Drop\n    inFlight: 16\n    steps:\n" +
		"      - name: get\n        op: http\n        kind: get\n        url: " + srv.URL + "/\n        timeout: 2s\n      - end: true\n" +
		"metrics:\n  - {scenario: s, step: get}\n"
	if err := os.WriteFile(plan, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	hist := filepath.Join(dir, "hist")
	runOnce := func(name string) {
		out := filepath.Join(dir, name)
		code := cli.Execute([]string{"run", plan, "--out", out, "--history", hist, "--quiet"})
		if code != 0 && code != 2 {
			t.Fatalf("run exit %d", code)
		}
		if got := cli.Execute([]string{"compare", out, out}); got != code {
			t.Fatalf("self comparison exit %d, want %d", got, code)
		}
	}
	runOnce("a")
	runOnce("b")
	runOnce("c")
	recs, err := history.List(hist)
	if err != nil || len(recs) != 3 {
		t.Fatalf("history %d records %v", len(recs), err)
	}
	if !strings.HasPrefix(recs[0].RunID, "run-") || recs[0].Counters["ops.total"] == 0 {
		t.Fatalf("record %+v", recs[0])
	}
}
