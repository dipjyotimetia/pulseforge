//go:build linux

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
	"syscall"
	"testing"
	"time"
)

// procsWith lists processes (other than this test) whose command line
// mentions marker.
func procsWith(t *testing.T, marker string) []string {
	t.Helper()
	ents, err := os.ReadDir("/proc")
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range ents {
		raw, err := os.ReadFile(filepath.Join("/proc", e.Name(), "cmdline"))
		if err != nil || !bytes.Contains(raw, []byte(marker)) {
			continue
		}
		stat, _ := os.ReadFile(filepath.Join("/proc", e.Name(), "stat"))
		if bytes.Contains(stat, []byte(") Z ")) {
			continue // a zombie sends no load
		}
		out = append(out, e.Name()+":"+strings.ReplaceAll(string(raw), "\x00", " "))
	}
	return out
}

func waitNoProcs(t *testing.T, marker string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		left := procsWith(t, marker)
		if len(left) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("worker processes still running: %v", left)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func localSignalSetup(t *testing.T) (bin, scenario, evidence string, hits *atomic.Int64) {
	bin = buildTyphon(t)
	hits = new(atomic.Int64)
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits.Add(1) }))
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	scenario = filepath.Join(dir, "sigterm-local.yaml")
	src := "name: sig\nseed: 1\nhardEnd: 60s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: ping\n    workload: constant:20/s\n    overload: Drop\n    slots: 1\n    inFlight: 4\n    steps:\n" +
		"      - name: get\n        op: http\n        kind: get\n        url: " + srv.URL + "/\n        timeout: 2s\n      - end: true\n" +
		"metrics:\n  - {scenario: ping, step: get, measure: latency_nano}\n"
	if err := os.WriteFile(scenario, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	return bin, scenario, filepath.Join(dir, "evidence"), hits
}

func startLocal(t *testing.T, bin, scenario, evidence string, hits *atomic.Int64) *exec.Cmd {
	t.Helper()
	c := exec.Command(bin, "local", "--processes", "2", "--quiet", "--evidence-dir", evidence, scenario)
	var out bytes.Buffer
	c.Stdout, c.Stderr = &out, &out
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = c.Process.Kill()
		if t.Failed() {
			t.Logf("local output:\n%s", out.String())
		}
	})
	deadline := time.Now().Add(60 * time.Second)
	for hits.Load() < 20 {
		if time.Now().After(deadline) {
			t.Fatalf("load never started; output:\n%s", out.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
	return c
}

// H3: SIGTERM to `local` stops the load, merges what the workers measured,
// exits 2 (invalid), and leaves no worker process behind.
func TestLocalSIGTERMStopsWorkersAndFinishesInvalid(t *testing.T) {
	bin, scenario, evidence, hits := localSignalSetup(t)
	c := startLocal(t, bin, scenario, evidence, hits)
	if err := c.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- c.Wait() }()
	select {
	case err := <-done:
		ee, ok := err.(*exec.ExitError)
		if !ok || ee.ExitCode() != 2 {
			t.Fatalf("local exit %v, want 2 (invalid)", err)
		}
	case <-time.After(60 * time.Second):
		t.Fatal("local did not exit after SIGTERM")
	}
	waitNoProcs(t, scenario)
	raw, err := os.ReadFile(filepath.Join(runDir(t, evidence, "sig"), "merged", "summary.json"))
	if err != nil {
		t.Fatalf("no merged summary after SIGTERM: %v", err)
	}
	if !bytes.Contains(raw, []byte("run_interrupted")) {
		t.Fatalf("summary does not record the interruption:\n%s", raw)
	}
	// Load stopped with the run.
	n := hits.Load()
	time.Sleep(500 * time.Millisecond)
	if hits.Load() != n {
		t.Fatal("load continued after local exited")
	}
}

// H3: a `local` killed outright (SIGKILL, no chance to clean up) still
// leaves no worker sending load: the kernel signals them on parent death.
func TestLocalSIGKILLLeavesNoWorkers(t *testing.T) {
	bin, scenario, evidence, hits := localSignalSetup(t)
	c := startLocal(t, bin, scenario, evidence, hits)
	if err := c.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = c.Wait()
	waitNoProcs(t, scenario)
}
