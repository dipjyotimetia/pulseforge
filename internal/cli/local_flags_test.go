package cli_test

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/controller"
)

// D6 and R3: `local` takes run's --duration, --gate, --allow, --html,
// --history and --out, and prints a viewer token for its dashboard.
func TestLocalRunFlagsAndViewerToken(t *testing.T) {
	bin := buildTyphon(t)
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()
	dir := t.TempDir()
	scenario := filepath.Join(dir, "flags.yaml")
	// hardEnd 60s is overridden by --duration 2s; the target is allowed only
	// by --allow.
	src := "name: flags\nseed: 1\nhardEnd: 60s\nscenarios:\n" +
		"  - name: ping\n    workload: constant:10/s\n    overload: Drop\n    slots: 1\n    inFlight: 4\n    steps:\n" +
		"      - name: get\n        op: http\n        kind: get\n        url: " + srv.URL + "/\n        timeout: 2s\n      - end: true\n" +
		"metrics:\n  - {scenario: ping, step: get, measure: latency_nano}\n"
	if err := os.WriteFile(scenario, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	html := filepath.Join(dir, "report.html")
	out := filepath.Join(dir, "out")
	hist := filepath.Join(dir, "hist")
	c := exec.Command(bin, "local", "--processes", "2", "--quiet", "--duration", "2s", "--allow", "127.0.0.1",
		"--gate", "missed_arrival_rate=off", "--gate", "p99_scheduler_lag=off", "--gate", "p99_queue_wait=off",
		"--html", html, "--out", out, "--history", hist, "--evidence-dir", filepath.Join(dir, "evidence"), scenario)
	var buf bytes.Buffer
	c.Stdout, c.Stderr = &buf, &buf
	start := time.Now()
	err := c.Run()
	if err != nil {
		t.Fatalf("local: %v\n%s", err, buf.String())
	}
	if el := time.Since(start); el > 45*time.Second {
		t.Fatalf("--duration 2s ignored: took %s", el)
	}
	for _, p := range []string{html, filepath.Join(out, "summary.json"), filepath.Join(hist, "history.jsonl")} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("missing %s: %v\n%s", p, err, buf.String())
		}
	}
	raw, _ := os.ReadFile(filepath.Join(out, "summary.json"))
	if bytes.Contains(raw, []byte(`"missed_arrival_rate"`)) {
		t.Fatalf("--gate missed_arrival_rate=off not applied:\n%s", raw)
	}
	m := regexp.MustCompile(`viewer:\S+`).FindString(buf.String())
	if m == "" {
		t.Fatalf("no viewer token printed:\n%s", buf.String())
	}
	if !strings.Contains(buf.String(), "dashboard http://127.0.0.1:") {
		t.Fatalf("no dashboard address:\n%s", buf.String())
	}
	if _, err := controller.ParseToken("x", m); err == nil {
		t.Fatal("token parsed with a wrong secret")
	}
}
