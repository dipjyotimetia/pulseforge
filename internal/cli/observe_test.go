package cli

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/engine/summary"
	"github.com/dipjyotimetia/pulseforge/internal/history"
)

// run executes the CLI in-process and returns stdout and the exit code.
func runCLI(t *testing.T, args ...string) (string, int) {
	t.Helper()
	root := newRoot()
	var out bytes.Buffer
	root.SetOut(&out)
	root.SetErr(io.Discard)
	root.SetArgs(args)
	err := root.Execute()
	code := 0
	if err != nil {
		if exit, ok := errors.AsType[*ExitError](err); ok {
			code = exit.ExitCode()
		} else {
			code = 3
		}
	}
	return out.String(), code
}

// slowFastPlan has a fast step whose metric sorts first and a slow one
// after it: the history p99 used to be the alphabetically first metric's.
func slowFastPlan(t *testing.T, url string) string {
	t.Helper()
	src := "name: hist\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n  - name: s\n    workload: constant:10/s\n    overload: Drop\n    inFlight: 16\n    steps:\n" +
		"      - name: alpha\n        op: http\n        kind: get\n        url: " + url + "/fast\n        timeout: 2s\n" +
		"      - name: zulu\n        op: http\n        kind: get\n        url: " + url + "/slow\n        timeout: 2s\n      - end: true\n" +
		"metrics:\n  - {scenario: s, step: alpha}\n  - {scenario: s, step: zulu}\n"
	p := filepath.Join(t.TempDir(), "p.yaml")
	if err := os.WriteFile(p, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func slowFastServer(t *testing.T) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			time.Sleep(40 * time.Millisecond)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestHistoryStoresEveryMetricAndListsHumanUnits(t *testing.T) {
	srv := slowFastServer(t)
	plan := slowFastPlan(t, srv.URL)
	dir := t.TempDir()
	hist := filepath.Join(dir, "hist")
	_, code := runCLI(t, "run", plan, "--out", filepath.Join(dir, "ev"), "--history", hist, "--quiet")
	if code == 3 {
		t.Fatalf("run exit %d", code)
	}
	recs, err := history.List(hist)
	if err != nil || len(recs) != 1 {
		t.Fatalf("history %v %v", recs, err)
	}
	rec := recs[0]
	fast, slow := rec.Metrics["s.alpha.latency_nano"], rec.Metrics["s.zulu.latency_nano"]
	if fast.Count == 0 || slow.Count == 0 {
		t.Fatalf("metrics %+v", rec.Metrics)
	}
	if slow.P99Nanos < int64(40*time.Millisecond) || slow.P50Nanos > slow.P95Nanos || slow.P95Nanos > slow.P99Nanos || slow.RatePerS <= 0 {
		t.Fatalf("slow metric %+v", slow)
	}
	if worst := max(fast.P99Nanos, slow.P99Nanos); rec.P99Nanos != worst {
		t.Fatalf("record p99 %d is not the worst metric's %d", rec.P99Nanos, worst)
	}
	if rec.Scenario != "hist" || rec.Verdict == "" || rec.RunID == "" || rec.AtUnixNano == 0 {
		t.Fatalf("record header %+v", rec)
	}
	out, code := runCLI(t, "history", "list", hist)
	if code != 0 {
		t.Fatalf("history list exit %d", code)
	}
	for _, want := range []string{"s.alpha.latency_nano", "s.zulu.latency_nano", "ms", "/s", rec.RunID, rec.Verdict, "hist"} {
		if !strings.Contains(out, want) {
			t.Errorf("history list lacks %q:\n%s", want, out)
		}
	}
	if _, code := runCLI(t, "history", "list", filepath.Join(dir, "missingdir")); code != 3 {
		t.Fatalf("history list on a missing dir exited %d, want 3", code)
	}
	if out, code := runCLI(t, "history", "list", t.TempDir()); code != 0 || strings.TrimSpace(out) != "empty" {
		t.Fatalf("empty dir: %q %d", out, code)
	}
}

// --junit, --out-requests and summary.json come out of one run, and
// --prom-remote-write pushes with the configured header.
func TestRunObservabilityOutputs(t *testing.T) {
	srv := slowFastServer(t)
	plan := slowFastPlan(t, srv.URL)
	var mu sync.Mutex
	var pushes int
	var auth string
	rw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		pushes++
		auth = r.Header.Get("Authorization")
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(rw.Close)
	dir := t.TempDir()
	ev := filepath.Join(dir, "ev")
	junit := filepath.Join(dir, "junit.xml")
	reqs := filepath.Join(dir, "requests.jsonl")
	_, code := runCLI(t, "run", plan, "--out", ev, "--quiet", "--junit", junit, "--out-requests", reqs,
		"--prom-remote-write", rw.URL, "--prom-remote-write-header", "Authorization=Bearer t0k")
	if code == 3 {
		t.Fatalf("exit %d", code)
	}
	s, err := summary.Read(filepath.Join(ev, "summary.json"))
	if err != nil {
		t.Fatal(err)
	}
	if s.ExitCode != code {
		t.Fatalf("summary exit %d, process %d", s.ExitCode, code)
	}
	raw, err := os.ReadFile(junit)
	if err != nil || !strings.Contains(string(raw), "<testsuites") || !strings.Contains(string(raw), `classname="pulseforge.run"`) {
		t.Fatalf("junit %v\n%s", err, raw)
	}
	lines, err := os.ReadFile(reqs)
	if err != nil {
		t.Fatal(err)
	}
	n := strings.Count(string(lines), "\n")
	if uint64(n) != s.Counters["ops.total"] || n == 0 {
		t.Fatalf("%d request rows, %d ops", n, s.Counters["ops.total"])
	}
	mu.Lock()
	defer mu.Unlock()
	if pushes == 0 || auth != "Bearer t0k" {
		t.Fatalf("remote-write pushes %d auth %q", pushes, auth)
	}
	if _, code := runCLI(t, "run", plan, "--out", filepath.Join(dir, "ev2"), "--sample-rate", "2"); code != 3 {
		t.Fatalf("--sample-rate 2 exit %d, want 3", code)
	}
	if _, code := runCLI(t, "run", plan, "--out", filepath.Join(dir, "ev3"), "--prom-remote-write-header", "A=b"); code != 3 {
		t.Fatalf("header without URL exit %d, want 3", code)
	}
}
