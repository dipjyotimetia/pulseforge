package run_test

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/compiler"
	ce "github.com/dipjyotimetia/pulseforge/conformance/evidence"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/engine/run"
	"github.com/dipjyotimetia/pulseforge/engine/verdict"
)

func TestExecuteAgainstHTTP(t *testing.T) {
	var mu sync.Mutex
	var paths []string
	var idem string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		idem = r.Header.Get("Idempotency-Key")
		mu.Unlock()
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(srv.Close)

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "rows.csv"), []byte("path\nping\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	scenario := filepath.Join(dir, "scenario.yaml")
	body := strings.ReplaceAll(httpScenario, "SERVER", srv.URL)
	if err := os.WriteFile(scenario, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, diags, err := compiler.Compile([]string{scenario}, compiler.Options{})
	if err != nil {
		t.Fatalf("compile: %v %v", err, diags)
	}
	var hooks []string
	out := filepath.Join(dir, "evidence")
	summary, err := run.Execute(context.Background(), run.Config{
		Plan:        plan,
		MaxArrivals: 3,
		OutDir:      out,
		BaseDir:     dir,
		RunID:       "e2e-run",
		Hook: func(_ context.Context, command string) error {
			hooks = append(hooks, command)
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if summary.ExitCode != 0 {
		t.Fatalf("exit %d report %+v", summary.ExitCode, summary.Report)
	}
	if err := ce.ValidateBundleDir(out); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if !contains(paths, "/ping") {
		t.Fatalf("paths %v", paths)
	}
	if !strings.HasPrefix(idem, "e2e-run-") {
		t.Fatalf("idempotency %q", idem)
	}
	if !contains(hooks, "setup:ready") || !contains(hooks, "teardown:done") {
		t.Fatalf("hooks %v", hooks)
	}
}

func TestDebugPinpointsAssert(t *testing.T) {
	dir := t.TempDir()
	scenario := filepath.Join(dir, "bad.yaml")
	const src = "name: bad\nseed: 1\nhardEnd: 2s\nscenarios:\n  - name: check\n    workload: closed:1\n    overload: Drop\n    slots: 1\n    steps:\n      - assert: \"slots[0] != ''\"\n      - end: true\n"
	if err := os.WriteFile(scenario, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, _, err := compiler.Compile([]string{scenario}, compiler.Options{})
	if err != nil {
		t.Fatal(err)
	}
	summary, err := run.Execute(context.Background(), run.Config{
		Plan:        plan,
		MaxArrivals: 1,
		OutDir:      filepath.Join(dir, "evidence"),
		BaseDir:     dir,
		Debug:       true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if summary.ExitCode != 1 {
		t.Fatalf("exit %d", summary.ExitCode)
	}
	var line int
	for i, text := range strings.Split(src, "\n") {
		if strings.Contains(text, "assert:") {
			line = i + 1
		}
	}
	found := false
	for _, step := range summary.Trace {
		if int(step.Line) == line && strings.Contains(step.Detail, "assert") {
			found = true
		}
	}
	if !found {
		t.Fatalf("trace %+v want line %d", summary.Trace, line)
	}
}

func TestInvalidGateExitCode(t *testing.T) {
	dir := t.TempDir()
	scenario := filepath.Join(dir, "ok.yaml")
	const src = "name: ok\nseed: 1\nhardEnd: 2s\nscenarios:\n  - name: check\n    workload: closed:1\n    overload: Drop\n    slots: 1\n    steps:\n      - end: true\n"
	if err := os.WriteFile(scenario, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, _, err := compiler.Compile([]string{scenario}, compiler.Options{})
	if err != nil {
		t.Fatal(err)
	}
	summary, err := run.Execute(context.Background(), run.Config{
		Plan:        plan,
		MaxArrivals: 1,
		OutDir:      filepath.Join(dir, "evidence"),
		BaseDir:     dir,
		Gates: map[string]verdict.Gate{
			"ops.completed": {Comparison: "lte", Limit: 0},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if summary.ExitCode != 2 || !summary.Report.Invalid {
		t.Fatalf("exit %d invalid %v", summary.ExitCode, summary.Report.Invalid)
	}
}

func contains(list []string, want string) bool {
	for _, s := range list {
		if s == want {
			return true
		}
	}
	return false
}

func TestExecutorQueueDropRecordsMiss(t *testing.T) {
	var once sync.Once
	var status bytes.Buffer
	sum, err := run.Execute(context.Background(), run.Config{
		Plan:          endPlan("Drop"),
		Executors:     1,
		QueueCap:      1,
		MaxArrivals:   80,
		HardEnd:       time.Second,
		OutDir:        filepath.Join(t.TempDir(), "evidence"),
		AllowHighLoad: true,
		Status:        &status,
		Hold: func(ctx context.Context) {
			once.Do(func() {
				select {
				case <-ctx.Done():
				case <-time.After(150 * time.Millisecond):
				}
			})
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if sum.Misses == 0 {
		t.Fatalf("expected admission misses, dispatched %d status %s", sum.Dispatched, status.String())
	}
	p99 := statusLag(t, status.String())
	if p99 < int64(20*time.Millisecond) {
		t.Fatalf("p99 lag %d does not include queue wait", p99)
	}
}

func TestAbortInvalidatesRun(t *testing.T) {
	sum, err := run.Execute(context.Background(), run.Config{
		Plan:        endPlan("Abort"),
		Executors:   1,
		QueueCap:    1,
		MaxArrivals: 40,
		HardEnd:     2 * time.Second,
		OutDir:      filepath.Join(t.TempDir(), "evidence"),
		Hold: func(ctx context.Context) {
			<-ctx.Done()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if sum.ExitCode != 2 || !sum.Report.Invalid {
		t.Fatalf("exit %d invalid %v", sum.ExitCode, sum.Report.Invalid)
	}
}

func endPlan(policy string) *planv0.Plan {
	return &planv0.Plan{
		Header: &planv0.Header{Name: "q", Seed: 1},
		Scenarios: []*planv0.Scenario{{
			WorkloadModel:  "constant:5000/s",
			OverloadPolicy: policy,
			EntryStep:      0,
		}},
		Steps: []*planv0.Step{{Opcode: planv0.Opcode_END}},
	}
}

func statusLag(t *testing.T, line string) int64 {
	t.Helper()
	fields := strings.Fields(line)
	for i, f := range fields {
		if f == "p99_sched_lag_ns" && i+1 < len(fields) {
			n, err := strconv.ParseInt(fields[i+1], 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			return n
		}
	}
	t.Fatalf("no lag in %q", line)
	return 0
}

const httpScenario = `name: ping
seed: 1
hardEnd: 5s
allowHosts: ["127.0.0.1"]
scenarios:
  - name: ping
    workload: constant:1000/s
    overload: Drop
    slots: 1
    inFlight: 4
    steps:
      - name: get
        op: http
        kind: get
        url: SERVER/{{0}}
        timeout: 2s
      - end: true
metrics:
  - {scenario: ping, step: get, measure: latency_nano}
thresholds:
  - {metric: 0, statistic: p99, comparison: lte, limit: 5000000000, window: steady}
hooks:
  setup: ["setup:ready"]
  teardown: ["teardown:done"]
dataSources:
  - {location: rows.csv, format: csv, selection: sequential, partition: shard}
`
