package cli

import (
	"path/filepath"
	"strings"
	"testing"
)

// A staged profile longer than the run is warned about, and a CI job can
// fail such a run with a gate on the counter.
func TestGateOnArrivalsBeyondEnd(t *testing.T) {
	srv := dxTarget(t)
	dir := t.TempDir()
	scenario := filepath.Join(dir, "s.yaml")
	dxWrite(t, scenario, "name: s\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n  - name: a\n    workload: stages:5/s,1m:5/s\n    steps:\n      - {name: g, op: http, kind: get, url: "+srv.URL+"/}\n      - end: true\n")
	_, stderr, code := dxRun(t, nil, "run", scenario, "--out", filepath.Join(dir, "ev"), "--quiet", "--gate", "p99_scheduler_lag=off", "--gate", "p99_queue_wait=off", "--gate", "arrivals.beyond_end=lte:0")
	if code != 2 || !strings.Contains(stderr, "its stages last 1m0s but the run ends after 1s") {
		t.Fatalf("exit %d, stderr %s", code, stderr)
	}
	if _, _, code := dxRun(t, nil, "run", scenario, "--out", filepath.Join(dir, "ev2"), "--quiet", "--gate", "p99_scheduler_lag=off", "--gate", "p99_queue_wait=off"); code != 0 {
		t.Fatalf("without the gate a cut profile still passes as before, got exit %d", code)
	}
}
