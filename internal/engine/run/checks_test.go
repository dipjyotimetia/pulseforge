package run

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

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
