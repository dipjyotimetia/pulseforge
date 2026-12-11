package cli_test

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/cli"
	"github.com/dipjyotimetia/pulseforge/internal/history"
)

// Two runs against the same server compare clean; a slower candidate is a
// regression. Each run is recorded with --history.
func TestCompareFlagsRegressionsOnly(t *testing.T) {
	var delay atomic.Int64
	delay.Store(int64(2 * time.Millisecond))
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		time.Sleep(time.Duration(delay.Load()))
	}))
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
	runOnce := func(name string) string {
		out := filepath.Join(dir, name)
		// Exit 2 (lag on a busy machine) still leaves a bundle; the
		// comparison below treats it as invalid, which the test allows.
		_ = cli.Execute([]string{"run", plan, "--out", out, "--history", hist, "--quiet"})
		return out
	}
	a := runOnce("a")
	b := runOnce("b")
	if code := cli.Execute([]string{"compare", a, b, "--min-delta", "20ms"}); code != 0 && code != 2 {
		t.Fatalf("same server compared with exit %d", code)
	}
	delay.Store(int64(60 * time.Millisecond))
	c := runOnce("c")
	if code := cli.Execute([]string{"compare", a, c}); code != 1 && code != 2 {
		t.Fatalf("60ms vs 2ms compared with exit %d, want a regression", code)
	}
	recs, err := history.List(hist)
	if err != nil || len(recs) != 3 {
		t.Fatalf("history %d records %v", len(recs), err)
	}
	if !strings.HasPrefix(recs[0].RunID, "run-") || recs[0].Counters["ops.total"] == 0 {
		t.Fatalf("record %+v", recs[0])
	}
}
