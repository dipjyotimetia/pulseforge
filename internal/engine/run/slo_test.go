package run

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/dipjyotimetia/typhon/internal/engine/summary"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

// SLOs declared in the scenario are judged as the run's SLA and reported
// with their error budget and burn rate in summary.json.
func TestSLOsJudgedAndReported(t *testing.T) {
	srv := latencyServer(t)
	plan := compileYAML(t, "name: slo\nseed: 1\nhardEnd: 2s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: shop\n    workload: constant:20/s\n    overload: Drop\n    slots: 1\n    steps:\n"+
		"      - name: browse\n        op: http\n        kind: get\n        url: "+srv.URL+"/fast\n"+
		"      - name: pay\n        op: http\n        kind: get\n        url: "+srv.URL+"/slow\n      - end: true\n"+
		"slos:\n"+
		"  - {name: pay-available, scenario: shop, step: pay, sli: availability, objective: 99%}\n"+
		"  - {name: pay-fast, scenario: shop, step: pay, sli: latency, threshold: 20ms, objective: 99%}\n"+
		"  - {name: pay-fast-report, scenario: shop, step: pay, sli: latency, threshold: 20ms, objective: 99%, enforce: false}\n"+
		"  - {name: shop-journeys, scenario: shop, sli: availability, objective: 99%}\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "o"), AllowHosts: []string{"127.0.0.1"}, Gates: sloTestGates()})
	if err != nil {
		t.Fatal(err)
	}
	// Every pay request takes 60ms: the 20ms SLO (an SLA) fails the run.
	if sum.ExitCode != 1 {
		t.Fatalf("exit %d, want 1 (pay-fast missed); objectives %+v", sum.ExitCode, sum.Report.Objectives)
	}
	s, err := summary.FromEvidenceDir(sum.BundleDir)
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]int{}
	for i, r := range s.SLOs {
		byName[r.Name] = i
	}
	if len(s.SLOs) != 4 {
		t.Fatalf("summary slos %+v", s.SLOs)
	}
	avail := s.SLOs[byName["pay-available"]]
	if !avail.Met || avail.Valid == 0 || avail.Bad != 0 || avail.BudgetRemaining != 1 || !avail.Enforced {
		t.Fatalf("pay-available %+v", avail)
	}
	fast := s.SLOs[byName["pay-fast"]]
	if fast.Met || fast.Good != 0 || fast.BudgetConsumed < 50 || fast.BudgetExhaustedAtS == nil || len(fast.Burn) == 0 {
		t.Fatalf("pay-fast %+v", fast)
	}
	fired := false
	for _, a := range fast.Alerts {
		fired = fired || (a.Name == "fast" && a.Fired)
	}
	if !fired {
		t.Fatalf("pay-fast burned its whole budget but the fast-burn alert did not fire: %+v", fast.Alerts)
	}
	if r := s.SLOs[byName["pay-fast-report"]]; r.Met || r.Enforced {
		t.Fatalf("report-only slo %+v", r)
	}
	if j := s.SLOs[byName["shop-journeys"]]; !j.Met || j.Valid == 0 || j.Scope != "shop journeys" {
		t.Fatalf("shop-journeys %+v", j)
	}
	// The run counts ops that succeeded within each latency SLO's
	// threshold: pay never did (60ms against 20ms).
	if n, ok := sum.Counters["shop.pay.latency_nano.slo_good.20000000"]; !ok || n != 0 {
		t.Fatalf("slo_good counter %d present %v, want 0 and present", n, ok)
	}
	// The report-only SLO missed too, but its record passes.
	for i := range sum.Report.Objectives {
		o := &sum.Report.Objectives[i]
		if o.Statistic == "slo-report:latency:20000000:pay-fast-report" && !o.Passed {
			t.Fatalf("report-only objective failed the gate: observed %v", o.Observed)
		}
	}
}

// An SLO is the scenario's error budget: failures within it do not fail
// the run, while the same failures without an SLO do (exit 1).
func TestSLOErrorBudgetToleratesFailures(t *testing.T) {
	var n atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if n.Add(1)%10 == 0 {
			w.WriteHeader(http.StatusInternalServerError) // 10% fail
		}
	}))
	t.Cleanup(srv.Close)
	src := "name: budget\nseed: 1\nhardEnd: 2s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: shop\n    workload: constant:20/s\n    overload: Drop\n    slots: 1\n    steps:\n" +
		"      - {name: pay, op: http, kind: get, url: '" + srv.URL + "/pay', expectStatus: [200]}\n      - end: true\n"
	run := func(src string) Summary {
		t.Helper()
		sum, err := Execute(context.Background(), Config{Plan: compileYAML(t, src), OutDir: filepath.Join(t.TempDir(), "o"), AllowHosts: []string{"127.0.0.1"}, Gates: sloTestGates()})
		if err != nil {
			t.Fatal(err)
		}
		return sum
	}
	if sum := run(src); sum.ExitCode != 1 || sum.Failed == 0 {
		t.Fatalf("no SLO: exit %d failed %d, want 1 with failures", sum.ExitCode, sum.Failed)
	} else {
		assertExitAgrees(t, sum, 1)
		// Only journeys failed: the verdict says so, not objective_fail.
		rep, err := summary.LoadVerdict(sum.BundleDir)
		if err != nil {
			t.Fatal(err)
		}
		if rep.ObjectiveFail || !rep.JourneyFail || sum.Report.ObjectiveFail || !sum.Report.JourneyFail {
			t.Fatalf("journeys only: report objective_fail %v journey_fail %v, run %v %v", rep.ObjectiveFail, rep.JourneyFail, sum.Report.ObjectiveFail, sum.Report.JourneyFail)
		}
	}
	sum := run(src + "slos:\n  - {name: pay-ok, scenario: shop, step: pay, sli: availability, objective: 80%}\n")
	if sum.Failed == 0 || sum.ExitCode != 0 {
		t.Fatalf("within budget: exit %d failed %d, want 0 with failures (the SLO judges them)", sum.ExitCode, sum.Failed)
	}
	assertExitAgrees(t, sum, 0)
	sum = run(src + "slos:\n  - {name: pay-ok, scenario: shop, step: pay, sli: availability, objective: 99%}\n")
	if sum.ExitCode != 1 {
		t.Fatalf("budget overspent: exit %d, want 1", sum.ExitCode)
	}
	assertExitAgrees(t, sum, 1)
}

// assertExitAgrees checks that the run, run.json, summary.json and the
// verdict `typhon report` recomputes from the bundle give one exit code.
// summary.json used to fail a run whose journey failures an SLO had
// tolerated, because it forced exit 1 whenever journeys failed.
func assertExitAgrees(t *testing.T, sum Summary, want int) {
	t.Helper()
	if sum.ExitCode != want {
		t.Fatalf("run exit %d, want %d", sum.ExitCode, want)
	}
	raw, err := os.ReadFile(filepath.Join(sum.BundleDir, "run.json"))
	if err != nil {
		t.Fatal(err)
	}
	var info struct {
		ExitCode int `json:"exit_code"`
	}
	if err := json.Unmarshal(raw, &info); err != nil {
		t.Fatal(err)
	}
	s, err := summary.Read(filepath.Join(sum.BundleDir, summary.FileName))
	if err != nil {
		t.Fatal(err)
	}
	rebuilt, err := summary.FromEvidenceDir(sum.BundleDir)
	if err != nil {
		t.Fatal(err)
	}
	rep, err := summary.LoadVerdict(sum.BundleDir)
	if err != nil {
		t.Fatal(err)
	}
	bundle, err := LoadBundle(sum.BundleDir)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]int{"run.json": info.ExitCode, "summary.json": s.ExitCode, "summary rebuilt": rebuilt.ExitCode, "report verdict": rep.ExitCode, "LoadBundle": bundle.Report.ExitCode}
	for where, code := range got {
		if code != want {
			t.Errorf("%s exit %d, want %d (all: %v)", where, code, want, got)
		}
	}
	if s.Verdict != summary.VerdictWord(want) {
		t.Errorf("summary.json verdict %q, want %q", s.Verdict, summary.VerdictWord(want))
	}
}

// sloTestGates are the default validity gates without the scheduler-lag
// gate. These tests judge exit codes 0 and 1; on a busy or virtualised
// machine a Go timer can wake 10 ms late with the process idle, so a
// 40-arrival run's lag p99 made them exit 2 about one run in five.
// The lag gate has tests of its own.
func sloTestGates() map[string]verdict.Gate {
	g := verdict.DefaultGates()
	delete(g, "p99_scheduler_lag")
	delete(g, "p99_queue_wait")
	return g
}
