package cli_test

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/cli"
)

// `controller --auto --html PATH` whose report cannot be written must not
// exit 0: `run --html` and `local --html` both fail (exit 3) when the report
// write fails, so CI does not pass a job whose requested report is missing.
func TestControllerHTMLWriteFailureExitsNonZero(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	dir := t.TempDir()
	scenario := filepath.Join(dir, "htmlfleet.yaml")
	src := "name: htmlfleet\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: ping\n    workload: constant:10/s\n    overload: Drop\n    slots: 1\n    inFlight: 4\n    steps:\n" +
		"      - name: get\n        op: http\n        kind: get\n        url: " + srv.URL + "/\n        timeout: 2s\n      - end: true\n"
	if err := os.WriteFile(scenario, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	// A path below a regular file cannot be created, even as root.
	blocker := filepath.Join(dir, "blocker")
	if err := os.WriteFile(blocker, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	htmlPath := filepath.Join(blocker, "report.html")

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
		ctrl <- cli.Execute([]string{"controller", "--auto", "--listen", addr, "--workers", "1",
			"--evidence-dir", evidence, "--register-timeout", "20s", "--finish-grace", "20s",
			"--gate", "missed_arrival_rate=off", "--gate", "p99_scheduler_lag=off", "--gate", "p99_queue_wait=off",
			"--html", htmlPath, scenario})
	}()
	worker := make(chan int, 1)
	go func() {
		worker <- cli.Execute([]string{"worker", "--controller", addr, "--subject", "w1", scenario})
	}()
	select {
	case code := <-worker:
		if code != 0 {
			t.Fatalf("worker exit %d", code)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("worker timed out")
	}
	var code int
	select {
	case code = <-ctrl:
	case <-time.After(30 * time.Second):
		t.Fatal("controller timed out")
	}
	raw, err := os.ReadFile(filepath.Join(runDir(t, evidence, "htmlfleet"), "merged", "summary.json"))
	if err != nil {
		t.Fatalf("controller exit %d, no summary: %v", code, err)
	}
	var sum struct {
		ExitCode int `json:"exit_code"`
	}
	if err := json.Unmarshal(raw, &sum); err != nil {
		t.Fatal(err)
	}
	if sum.ExitCode != 0 {
		t.Skipf("fleet verdict %d on this host; the case needs a passing verdict", sum.ExitCode)
	}
	if _, err := os.Stat(htmlPath); err == nil {
		t.Fatal("html report unexpectedly written")
	}
	if code == 0 {
		t.Fatalf("controller exit 0 although --html %s could not be written", htmlPath)
	}
}
