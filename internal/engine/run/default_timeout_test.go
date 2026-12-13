package run

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

// adapters.http.defaultTimeout used to do nothing for op steps without a
// timeout: the interpreter gave every such op the run's 60s default first,
// and the adapter only applies its own default to an op without a deadline.
// A 200ms defaultTimeout against a target that takes 2s now fails the op.
func TestAdapterDefaultTimeoutAppliesToOps(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(2 * time.Second):
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, "name: dt\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\n"+
		"adapters:\n  http:\n    defaultTimeout: 200ms\n"+
		"scenarios:\n  - name: s\n    workload: constant:2/s\n    overload: Drop\n    slots: 1\n    steps:\n"+
		"      - name: call\n        op: http\n        kind: get\n        url: "+srv.URL+"/\n      - end: true\n")
	t0 := time.Now()
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "o"),
		AllowHosts: []string{"127.0.0.1"}, GracefulStop: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if sum.Counters["ops.failed.timeout"] == 0 || sum.Completed != 0 {
		t.Fatalf("defaultTimeout 200ms against a 2s target: completed %d, timeouts %d (counters %v)", sum.Completed, sum.Counters["ops.failed.timeout"], sum.Counters)
	}
	if took := time.Since(t0); took > 2500*time.Millisecond {
		t.Fatalf("run took %s: ops waited for the target, not the 200ms default", took)
	}
}

func TestAdapterOpTimeoutsByCapability(t *testing.T) {
	plan := compileYAML(t, "name: dt\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\n"+
		"scenarios:\n  - name: s\n    workload: constant:1/s\n    overload: Drop\n    slots: 1\n    steps:\n"+
		"      - name: call\n        op: http\n        kind: get\n        url: http://127.0.0.1:1/\n      - end: true\n")
	if got := adapterOpTimeouts(plan); got != nil {
		t.Fatalf("plan without defaultTimeout: %v, want nil", got)
	}
}
