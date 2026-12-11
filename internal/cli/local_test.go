package cli_test

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/dipjyotimetia/pulseforge/internal/cli"
)

// buildPulseforge builds the real binary, which `local` starts as its
// worker processes.
func buildPulseforge(t *testing.T) string {
	t.Helper()
	if testing.Short() {
		t.Skip("builds the binary")
	}
	bin := filepath.Join(t.TempDir(), "pulseforge")
	out, err := exec.Command("go", "build", "-o", bin, "../../cmd/pulseforge").CombinedOutput()
	if err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	return bin
}

func TestLocalShardsAcrossWorkerProcesses(t *testing.T) {
	restore := cli.SetWorkerExecutable(buildPulseforge(t))
	defer restore()
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
	}))
	defer srv.Close()
	dir := t.TempDir()
	scenario := filepath.Join(dir, "local.yaml")
	src := "name: local\nseed: 1\nhardEnd: 3s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: ping\n    workload: constant:30/s\n    overload: Drop\n    slots: 1\n    inFlight: 4\n    steps:\n" +
		"      - name: get\n        op: http\n        kind: get\n        url: " + srv.URL + "/\n        timeout: 2s\n      - end: true\n" +
		"metrics:\n  - {scenario: ping, step: get, measure: latency_nano}\n"
	if err := os.WriteFile(scenario, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	evidence := filepath.Join(dir, "evidence")
	t.Setenv("PULSEFORGE_SECRET", "must-not-reach-workers")
	// Each worker sends about 30 arrivals, so its p99 scheduler lag is its
	// single slowest dispatch: one GC pause or a busy CI runner exceeds the
	// default 2ms gate and makes the run INVALID. This test checks sharding,
	// not generator timing, so the lag gate is set to 50ms.
	code := cli.Execute([]string{"local", "--processes", "3", "--quiet", "--gate", "p99_scheduler_lag=lte:50000000", "--evidence-dir", evidence, scenario})
	if code != 0 {
		t.Fatalf("local exit %d", code)
	}
	// Three shards of 30/s for 3s: about 90 requests in all, not 3x that.
	if n := hits.Load(); n < 80 || n > 100 {
		t.Fatalf("target saw %d requests, want about 90", n)
	}
	workers, err := os.ReadDir(filepath.Join(evidence, "local", "workers"))
	if err != nil || len(workers) != 3 {
		t.Fatalf("worker uploads %v %v", workers, err)
	}
	raw, err := os.ReadFile(filepath.Join(evidence, "local", "merged", "counters.json"))
	if err != nil || !bytes.Contains(raw, []byte(`"ops.total"`)) {
		t.Fatalf("merged counters %s %v", raw, err)
	}
}

func TestLocalWorkersDoNotInheritCredentials(t *testing.T) {
	env := cli.ScrubEnv([]string{"PATH=/bin", "PULSEFORGE_SECRET=s", "PULSEFORGE_TOKEN=t", "PULSEFORGE_SUBJECT=x", "HOME=/h"})
	if got := strings.Join(env, " "); got != "PATH=/bin HOME=/h" {
		t.Fatalf("env %s", got)
	}
}
