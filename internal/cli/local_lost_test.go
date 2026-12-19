//go:build linux

package cli_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/dipjyotimetia/typhon/internal/cli"
)

// One of three worker processes is killed a second into the run. Without a
// tolerance the fleet is invalid; with --max-lost-share above its third of
// the load it passes, and the verdict and fleet.json state the lost share.
func TestLocalLostWorkerTolerance(t *testing.T) {
	bin := buildTyphon(t)
	dir := t.TempDir()
	// The first worker started runs under timeout, which kills it. The
	// lock is the shell's own exclusive create (set -C opens the file with
	// O_EXCL), not mkdir: the workers start at once, and the mkdir of uutils
	// coreutils (Ubuntu 26.04's default) lets more than one of them win, so
	// two or three workers ran under timeout and the lost share was wrong.
	wrapper := filepath.Join(dir, "typhon-wrapper.sh")
	script := "#!/bin/sh\nif (set -C; : >\"" + filepath.Join(dir, "killed.lock") + "\") 2>/dev/null; then exec timeout -s KILL 3 \"" + bin + "\" \"$@\"; fi\nexec \"" + bin + "\" \"$@\"\n"
	if err := os.WriteFile(wrapper, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	restore := cli.SetWorkerExecutable(wrapper)
	defer restore()
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()
	scenario := filepath.Join(dir, "lost.yaml")
	src := "name: lost\nseed: 1\nhardEnd: 4s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: ping\n    workload: constant:30/s\n    overload: Drop\n    slots: 1\n    inFlight: 4\n    steps:\n" +
		"      - name: get\n        op: http\n        kind: get\n        url: " + srv.URL + "/\n        timeout: 2s\n      - end: true\n"
	if err := os.WriteFile(scenario, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		share string
		want  int
	}{{"0", 2}, {"0.5", 0}} {
		_ = os.Remove(filepath.Join(dir, "killed.lock"))
		evidence := filepath.Join(dir, "evidence-"+tc.share)
		code := cli.Execute([]string{"local", "--processes", "3", "--quiet", "--max-lost-share", tc.share,
			// Lost-load tolerance, not generator timing: timing gates off.
			"--gate", "p99_scheduler_lag=off", "--gate", "p99_queue_wait=off", "--gate", "missed_arrival_rate=off",
			"--evidence-dir", evidence, scenario})
		if code != tc.want {
			t.Fatalf("--max-lost-share %s: exit %d, want %d", tc.share, code, tc.want)
		}
		raw, err := os.ReadFile(filepath.Join(runDir(t, evidence, "lost"), "merged", "fleet.json"))
		if err != nil {
			t.Fatal(err)
		}
		var doc struct {
			Lost struct {
				Share float64 `json:"lost_load_share"`
			} `json:"lost"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil || doc.Lost.Share < 0.33 || doc.Lost.Share > 0.34 {
			t.Fatalf("fleet.json lost %s %v", raw, err)
		}
	}
}
