package run

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	ce "github.com/dipjyotimetia/pulseforge/conformance/evidence"
	"github.com/dipjyotimetia/pulseforge/internal/engine/verdict"
)

// Soft checks record pass and fail without failing the journey, and a
// threshold on metric checks judges their pass rate.
func TestSoftChecksCountedAndJudged(t *testing.T) {
	var n atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n.Add(1)%2 == 0 {
			_, _ = w.Write([]byte(`{"state":"bad"}`))
			return
		}
		_, _ = w.Write([]byte(`{"state":"ok"}`))
	}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, "name: c\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: constant:8/s\n    overload: Drop\n    slots: 1\n    inFlight: 4\n    steps:\n"+
		"      - name: get\n        op: http\n        kind: get\n        url: "+srv.URL+"/x\n        timeout: 1s\n"+
		"        captures: [{type: json_pointer, rule: /state, slot: 0}]\n"+
		"        checks:\n          - {name: state ok, expr: 'slot0 == \"ok\"'}\n"+
		"      - name: always\n        check: 'slot0 != \"\"'\n"+
		"      - end: true\n"+
		"thresholds:\n  - {metric: checks, statistic: rate, comparison: gte, limit: 99%}\n"+
		"  - {metric: checks.always, statistic: rate, comparison: gte, limit: 100%}\n")
	gates := verdict.DefaultGates()
	delete(gates, "p99_scheduler_lag") // judged elsewhere; keeps this test off the machine's load
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "o"), AllowHosts: []string{"127.0.0.1"}, Gates: gates})
	if err != nil {
		t.Fatal(err)
	}
	c := sum.Counters
	if sum.Failed != 0 || sum.Completed == 0 {
		t.Fatalf("checks must not fail journeys: failed %d completed %d", sum.Failed, sum.Completed)
	}
	if c["checks.total"] != 2*sum.Completed || c["checks.state ok.total"] != sum.Completed || c["checks.always.pass"] != sum.Completed {
		t.Fatalf("check counters %v (completed %d)", c, sum.Completed)
	}
	if p := c["checks.state ok.pass"]; p == 0 || p == sum.Completed {
		t.Fatalf("state ok passed %d of %d; want some failures", p, sum.Completed)
	}
	if sum.ExitCode != 1 || len(sum.Report.Objectives) != 2 || sum.Report.Objectives[0].Passed || !sum.Report.Objectives[1].Passed {
		t.Fatalf("exit %d objectives %+v", sum.ExitCode, sum.Report.Objectives)
	}
}

// A failed assertion or a capture that matched nothing is counted by
// reason and step, not only as a failed journey.
func TestJourneyFailureReasonsCounted(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"state":"bad"}`))
	}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, "name: c\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: a\n    workload: constant:4/s\n    overload: Drop\n    slots: 1\n    inFlight: 4\n    steps:\n"+
		"      - name: get\n        op: http\n        kind: get\n        url: "+srv.URL+"/x\n        timeout: 1s\n"+
		"        captures: [{type: json_pointer, rule: /state, slot: 0}]\n"+
		"      - name: state is ok\n        assert: 'slot0 == \"ok\"'\n"+
		"      - end: true\n"+
		"  - name: b\n    workload: constant:4/s\n    overload: Drop\n    slots: 1\n    inFlight: 4\n    steps:\n"+
		"      - name: tok\n        op: http\n        kind: get\n        url: "+srv.URL+"/y\n        timeout: 1s\n"+
		"        captures: [{type: json_pointer, rule: /token, slot: 0}]\n"+
		"      - end: true\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "o"), AllowHosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	c := sum.Counters
	if c["journey.failed.assert"] == 0 || c["journey.failed.capture_missing"] == 0 {
		t.Fatalf("missing failure reasons: %v", c)
	}
	var atStep bool
	for k := range c {
		if strings.HasPrefix(k, "journey.failed.assert@state is ok (") {
			atStep = true
		}
	}
	if !atStep {
		t.Fatalf("assert failure not attributed to its step: %v", c)
	}
	if c["journey.failed.assert"]+c["journey.failed.capture_missing"] != sum.Failed {
		t.Fatalf("reasons %v do not add up to %d failed journeys", c, sum.Failed)
	}
}

// The named counters used to overwrite both operands of the global rate.
func TestCheckCounterIsolationAndWindows(t *testing.T) {
	plan := compileYAML(t, `name: checkcounts
hardEnd: 1s
scenarios:
  - name: s
    workload: constant:4/s
    slots: 1
    steps:
      - name: pass
        check: 'false'
      - name: total
        check: 'true'
      - end: true
thresholds:
  - {metric: checks, statistic: rate, comparison: gte, limit: 99%}
  - {metric: checks.total, statistic: rate, comparison: gte, limit: 100%}
  - {metric: checks, statistic: rate, comparison: gte, limit: 50%, window: '0s..'}
  - {metric: checks.total, statistic: count, comparison: gte, limit: 1, window: '0s..'}
  - {metric: checks.total, statistic: count, comparison: lt, limit: 1, window: '2s..'}
  - {metric: checks.pass, statistic: count, comparison: gte, limit: 1}
`)
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"), Gates: map[string]verdict.Gate{}})
	if err != nil {
		t.Fatal(err)
	}
	if err := ce.ValidateBundleDir(sum.BundleDir); err != nil {
		t.Fatal(err)
	}
	if sum.ExitCode != 1 || len(sum.Report.Objectives) != 6 || sum.Report.Objectives[0].Observed != 0.5 {
		t.Fatalf("unexpected verdict %+v", sum.Report)
	}
	for i := range sum.Report.Objectives {
		o := &sum.Report.Objectives[i]
		if o.Passed != (i != 0) {
			t.Errorf("objective %d: %v", i, o)
		}
	}
}

func TestSocketErrorGate(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { panic(http.ErrAbortHandler) }))
	defer srv.Close()
	plan := compileYAML(t, "name: socket\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n  - name: s\n    workload: constant:4/s\n    slots: 1\n    steps:\n      - op: http\n        kind: get\n        url: "+srv.URL+"/\n      - end: true\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"), AllowHosts: []string{"127.0.0.1"}, Gates: map[string]verdict.Gate{"socket_errors": {Comparison: "lte", Limit: 0}}})
	if err != nil {
		t.Fatal(err)
	}
	if sum.Counters["credit_window_nano"] == 0 {
		t.Fatal("missing credit observation window")
	}
	if sum.ExitCode != 2 || sum.Counters["socket_errors"] == 0 {
		t.Fatalf("exit %d counters %v", sum.ExitCode, sum.Counters)
	}
}

func TestOverlappingCreditWaits(t *testing.T) {
	var w creditWaits
	for i, delta := range []int{1, 1, -1, -1, 1, -1} {
		w.change(delta, func() int64 { return int64(i) })
	}
	if w.elapsed != 4 {
		t.Fatalf("blocked for %d, want 4", w.elapsed)
	}
}
