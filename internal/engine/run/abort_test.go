package run

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

func TestAbortPlanKeepsOnlyAbortThresholds(t *testing.T) {
	if abortPlan(&planv0.Plan{Thresholds: []*planv0.Threshold{{Statistic: "p99"}}}) != nil {
		t.Fatal("a plan without abortOnFail thresholds needs no abort checks")
	}
	p := abortPlan(&planv0.Plan{Thresholds: []*planv0.Threshold{{Statistic: "p99"}, {Statistic: "p95", AbortOnFail: true}}})
	if p == nil || len(p.Thresholds) != 1 || p.Thresholds[0].GetStatistic() != "p95" {
		t.Fatalf("abortPlan = %v", p)
	}
}

func TestJudgeAbort(t *testing.T) {
	base := verdict.Report{Validity: []evidencev0.ValidityRecord{
		{Signal: "interrupted_journey_rate", Passed: false},
		{Signal: "missed_arrival_rate", Passed: true},
	}, ExitCode: 2, Invalid: true}
	got := judgeAbort(base, "p95 too high")
	if got.ExitCode != 1 || got.Invalid || !got.ObjectiveFail {
		t.Fatalf("an abort's own interruptions make it invalid: %+v", got)
	}
	base.Validity = append(base.Validity, evidencev0.ValidityRecord{Signal: "p99_scheduler_lag", Passed: false})
	if got := judgeAbort(base, "x"); got.ExitCode != 2 || !got.Invalid {
		t.Fatalf("another failed gate must keep the run invalid: %+v", got)
	}
	if got := judgeAbort(verdict.Report{ExitCode: 0}, ""); got.ExitCode != 0 {
		t.Fatal("no abort changed the verdict")
	}
}

// An abortOnFail latency threshold judged mid-run must not apply the
// final-only "every request failed" rule: a run whose first request
// failed was aborted at 1 s on a p95 well inside its limit.
func TestAbortIgnoresFirstFailedRequest(t *testing.T) {
	var n atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1) == 1 {
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, "name: ab\nseed: 1\nhardEnd: 2500ms\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: constant:2/s\n    steps:\n"+
		"      - {name: get, op: http, kind: get, url: '"+srv.URL+"/x', onError: continue}\n"+
		"thresholds:\n  - {step: s/get, p95: \"<500ms\", abortOnFail: true}\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "o"), AllowHosts: []string{"127.0.0.1"}, Gates: sloTestGates()})
	if err != nil {
		t.Fatal(err)
	}
	for i := range sum.Report.Validity {
		if sum.Report.Validity[i].Signal == "threshold_abort" {
			t.Fatalf("aborted on the first failed request: %+v", sum.Report)
		}
	}
	if sum.Counters["ops.total"] < 4 {
		t.Fatalf("ops.total %d: the run should have gone to its end", sum.Counters["ops.total"])
	}
}

// Requests in flight when an abortOnFail threshold stops the run are the
// abort's doing: they are not counted as cut_off errors, only apart.
func TestAbortCutRequestsAreNotErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(400 * time.Millisecond):
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, "name: ab\nseed: 1\nhardEnd: 10s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: constant:20/s\n    gracefulStop: 5s\n    steps:\n"+
		"      - {name: get, op: http, kind: get, url: '"+srv.URL+"/x'}\n"+
		"thresholds:\n  - {step: s/get, p95: \"<100ms\", abortOnFail: true}\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "o"), AllowHosts: []string{"127.0.0.1"}, Gates: sloTestGates()})
	if err != nil {
		t.Fatal(err)
	}
	if sum.ExitCode != 1 {
		t.Fatalf("exit %d, want 1 (aborted on the threshold)", sum.ExitCode)
	}
	c := sum.Counters
	if c["ops.failed.cut_off"] != 0 || c["ops.failed"] != 0 {
		t.Fatalf("cut_off errors %d failed %d: requests the abort cut are not the target's errors", c["ops.failed.cut_off"], c["ops.failed"])
	}
	if c[CutOffEdgeKey] == 0 {
		t.Fatal("the requests the abort cut are reported apart (ops.cut_off)")
	}
}
