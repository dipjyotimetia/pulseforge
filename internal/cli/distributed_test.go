package cli_test

import (
	"bytes"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/cli"
)

func TestProvisionAndImport(t *testing.T) {
	dir := t.TempDir()
	if code := cli.Execute([]string{"init", dir}); code != 0 {
		t.Fatalf("init %d", code)
	}
	scenario := filepath.Join(dir, "scenario.yaml")
	// Execute writes provision YAML to the process stdout. Capture it.
	old := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	code := cli.Execute([]string{"provision", "--image", "typhon:dev", "--workers", "2", scenario})
	_ = w.Close()
	os.Stdout = old
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(r)
	if code != 0 {
		t.Fatalf("provision %d\n%s", code, buf.String())
	}
	if !strings.Contains(buf.String(), "-worker\n") || !strings.Contains(buf.String(), "typhon:dev") {
		t.Fatalf("manifest missing worker image:\n%s", buf.String())
	}

	targets := filepath.Join(dir, "targets.txt")
	if err := os.WriteFile(targets, []byte("GET http://127.0.0.1:8080/health\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	r, w, err = os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	code = cli.Execute([]string{"import", "vegeta", targets})
	_ = w.Close()
	os.Stdout = old
	buf.Reset()
	_, _ = buf.ReadFrom(r)
	if code != 0 {
		t.Fatalf("import %d\n%s", code, buf.String())
	}
	if !strings.Contains(buf.String(), "kind: get") || !strings.Contains(buf.String(), "http://127.0.0.1:8080/health") {
		t.Fatalf("import yaml:\n%s", buf.String())
	}

	if code := cli.Execute([]string{"history", "list", dir}); code != 0 {
		t.Fatalf("history %d", code)
	}
}

func TestControllerPhase(t *testing.T) {
	dir := t.TempDir()
	if code := cli.Execute([]string{"init", dir}); code != 0 {
		t.Fatalf("init %d", code)
	}
	scenario := filepath.Join(dir, "scenario.yaml")
	oldIn := os.Stdin
	oldOut := os.Stdout
	inR, inW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdin = inR
	outR, outW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = outW
	if _, err := inW.WriteString("phase\n"); err != nil {
		t.Fatal(err)
	}
	_ = inW.Close()
	code := cli.Execute([]string{"controller", "--listen", "127.0.0.1:0", "--secret", "test-secret-0123456789abcdef0123456789", scenario})
	_ = outW.Close()
	os.Stdin = oldIn
	os.Stdout = oldOut
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(outR)
	if code != 0 {
		t.Fatalf("controller %d\n%s", code, buf.String())
	}
	if !strings.Contains(buf.String(), "validated") {
		t.Fatalf("stdout:\n%s", buf.String())
	}
}

// TestAutoDistributedRun drives a real two-worker run end to end: the
// controller in --auto mode waits for both workers, starts them, merges their
// evidence, and exits with the fleet verdict.
func TestAutoDistributedRun(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	dir := t.TempDir()
	scenario := filepath.Join(dir, "fleet.yaml")
	src := "name: fleet\nseed: 1\nhardEnd: 3s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: ping\n    workload: constant:20/s\n    overload: Drop\n    slots: 1\n    inFlight: 4\n    steps:\n" +
		"      - name: get\n        op: http\n        kind: get\n        url: " + srv.URL + "/\n        timeout: 2s\n      - end: true\n" +
		"metrics:\n  - {scenario: ping, step: get, measure: latency_nano}\n" +
		"thresholds:\n  - {metric: 0, statistic: p99, comparison: lte, limit: 2s}\n"
	if err := os.WriteFile(scenario, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()
	evidence := filepath.Join(dir, "evidence")

	t.Setenv("TYPHON_SECRET", "fleet-secret-0123456789abcdef0123456789")
	ctrl := make(chan int, 1)
	go func() {
		ctrl <- cli.Execute([]string{"controller", "--auto", "--listen", addr, "--workers", "2",
			"--evidence-dir", evidence, "--register-timeout", "30s", "--finish-grace", "30s", scenario})
	}()
	workers := make(chan int, 2)
	for _, sub := range []string{"w1", "w2"} {
		go func(sub string) {
			workers <- cli.Execute([]string{"worker", "--controller", addr, "--subject", sub, scenario})
		}(sub)
	}
	for range 2 {
		select {
		case code := <-workers:
			if code != 0 {
				t.Fatalf("worker exit %d", code)
			}
		case <-time.After(60 * time.Second):
			t.Fatal("worker timed out")
		}
	}
	var code int
	select {
	case code = <-ctrl:
	case <-time.After(60 * time.Second):
		t.Fatal("controller timed out")
	}
	// The process exit code is the fleet verdict in summary.json. A shared CI
	// host can legitimately miss the open-loop timing gates (missed arrivals,
	// scheduler lag) and be judged invalid; nothing else may fail.
	rawSummary, err := os.ReadFile(filepath.Join(runDir(t, evidence, "fleet"), "merged", "summary.json"))
	if err != nil {
		t.Fatalf("controller exit %d, no summary: %v", code, err)
	}
	var summary struct {
		ExitCode int `json:"exit_code"`
		Validity []struct {
			Signal string `json:"signal"`
			Passed bool   `json:"passed"`
		} `json:"validity"`
		Objectives []struct {
			Passed bool `json:"passed"`
		} `json:"thresholds"`
	}
	if err := json.Unmarshal(rawSummary, &summary); err != nil {
		t.Fatal(err)
	}
	if code != summary.ExitCode {
		t.Fatalf("controller exit %d, summary exit %d", code, summary.ExitCode)
	}
	if code != 0 && code != 2 {
		t.Fatalf("controller exit %d\n%s", code, rawSummary)
	}
	// Timing gates (and their per-worker records) depend on the CPU the
	// test machine has left, not on the code under test.
	timing := map[string]bool{"missed_arrival_rate": true, "p99_scheduler_lag": true, "p99_queue_wait": true}
	for _, v := range summary.Validity {
		sig := v.Signal
		if i := strings.LastIndexByte(sig, ':'); i >= 0 {
			sig = sig[i+1:]
		}
		if !v.Passed && !timing[sig] {
			t.Fatalf("validity %s failed\n%s", v.Signal, rawSummary)
		}
	}
	if len(summary.Objectives) != 1 || !summary.Objectives[0].Passed {
		t.Fatalf("objectives\n%s", rawSummary)
	}
	raw, err := os.ReadFile(filepath.Join(runDir(t, evidence, "fleet"), "merged", "latency.json"))
	if err != nil {
		t.Fatal(err)
	}
	var lat map[string]struct {
		Count uint64 `json:"count"`
	}
	if err := json.Unmarshal(raw, &lat); err != nil {
		t.Fatal(err)
	}
	got := lat["ping.get.latency_nano"].Count
	if got == 0 || int64(got) > hits.Load() {
		t.Fatalf("merged latency count %d, server hits %d\n%s", got, hits.Load(), raw)
	}
	// Two shards of 20/s over 3s split one arrival stream: about 60 in total.
	if got < 40 || got > 70 {
		t.Fatalf("merged count %d, want about 60", got)
	}
}

// An interactive run that was started and then aborted has no verdict, so
// the controller must not exit 0.
func TestControllerAbortIsNotSuccess(t *testing.T) {
	dir := t.TempDir()
	if code := cli.Execute([]string{"init", dir}); code != 0 {
		t.Fatalf("init %d", code)
	}
	scenario := filepath.Join(dir, "scenario.yaml")
	oldIn := os.Stdin
	inR, inW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdin = inR
	defer func() { os.Stdin = oldIn }()
	if _, err := inW.WriteString("start\nabort\n"); err != nil {
		t.Fatal(err)
	}
	_ = inW.Close()
	if code := cli.Execute([]string{"controller", "--listen", "127.0.0.1:0", "--secret", "test-secret-0123456789abcdef0123456789", "--evidence-dir", t.TempDir(), scenario}); code != 2 {
		t.Fatalf("controller exit %d, want 2", code)
	}
}
