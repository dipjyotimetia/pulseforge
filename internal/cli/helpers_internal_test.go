package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/capacity"
	"github.com/dipjyotimetia/pulseforge/internal/engine/run"
	"github.com/dipjyotimetia/pulseforge/internal/history"
	"github.com/dipjyotimetia/pulseforge/internal/importer"
)

func TestExitCode(t *testing.T) {
	boom := errors.New("boom")
	tests := []struct {
		name     string
		err      error
		wantCode int
		wantOut  string
	}{
		{"nil", nil, 0, ""},
		{"plain error", boom, 3, "boom\n"},
		{"exit error", &ExitError{Code: 2, Err: boom}, 2, "boom\n"},
		{"silent exit error", &ExitError{Code: 1}, 1, ""},
		{"zero code is one", &ExitError{Err: boom}, 1, "boom\n"},
		{"wrapped exit error", fmt.Errorf("ctx: %w", &ExitError{Code: 2, Err: boom}), 2, "boom\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var w bytes.Buffer
			if got := exitCode(&w, tt.err); got != tt.wantCode {
				t.Fatalf("exitCode() = %d, want %d", got, tt.wantCode)
			}
			if w.String() != tt.wantOut {
				t.Fatalf("printed %q, want %q", w.String(), tt.wantOut)
			}
		})
	}
}

func TestExitErrorMessage(t *testing.T) {
	if got := (&ExitError{Code: 4}).Error(); got != "exit 4" {
		t.Fatalf("Error() = %q", got)
	}
	boom := errors.New("boom")
	if !errors.Is(&ExitError{Code: 3, Err: boom}, boom) {
		t.Fatal("ExitError does not unwrap to its cause")
	}
}

func TestExecute(t *testing.T) {
	tests := []struct {
		name     string
		args     []string
		wantCode int
		wantOut  string
		wantErr  string
	}{
		{"version", []string{"version"}, 0, "pulseforge ", ""},
		{"unknown command", []string{"nope"}, 3, "", "unknown command"},
		{"missing scenario", []string{"validate", filepath.Join(t.TempDir(), "missing.yaml")}, 3, "", ""},
		{"bad flag", []string{"compare", "--tolerance", "x", "a", "b"}, 3, "", "invalid argument"},
		{"compare missing bundle", []string{"compare", filepath.Join(t.TempDir(), "a"), filepath.Join(t.TempDir(), "b")}, 3, "", ""},
		{"import unknown format", []string{"import", "nope", writeTemp(t, "x")}, 3, "", "import: unknown format nope"},
		{"capacity bad range", []string{"capacity", "--low", "5", "--high", "5", "s.yaml"}, 3, "", "capacity: need 0 <= --low < --high"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var out, errb bytes.Buffer
			code := execute(t.Context(), tt.args, &out, &errb)
			if code != tt.wantCode {
				t.Fatalf("code %d, want %d; stderr %s", code, tt.wantCode, errb.String())
			}
			if !strings.Contains(out.String(), tt.wantOut) {
				t.Fatalf("stdout %q does not contain %q", out.String(), tt.wantOut)
			}
			if !strings.Contains(errb.String(), tt.wantErr) {
				t.Fatalf("stderr %q does not contain %q", errb.String(), tt.wantErr)
			}
		})
	}
}

func writeTemp(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestSignalContextEndsWithParent(t *testing.T) {
	parent, cancel := context.WithCancel(t.Context())
	ctx, stop := signalContext(parent)
	defer stop()
	cancel()
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("signal context outlived its parent")
	}
}

func TestHostPromptOnlyOnTerminal(t *testing.T) {
	if p := hostPrompt(strings.NewReader("y\n"), &bytes.Buffer{}); p != nil {
		t.Fatal("a prompt on a non-terminal reader")
	}
	f, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if p := hostPrompt(f, &bytes.Buffer{}); p != nil {
		t.Fatal("a prompt on /dev/null")
	}
	if colorFor(&bytes.Buffer{}) {
		t.Fatal("color on a buffer")
	}
}

func TestLockFile(t *testing.T) {
	lock := lockFile{}.pin("a", "1").pin("b", "2").pin("a", "3")
	if len(lock.Adapters) != 2 || lock.Adapters[0] != (lockEntry{"a", "3"}) || lock.Adapters[1] != (lockEntry{"b", "2"}) {
		t.Fatalf("pin: %+v", lock.Adapters)
	}
	tests := []struct {
		name, adapter, digest, wantErr string
	}{
		{"match", "a", "3", ""},
		{"mismatch", "b", "9", "digest mismatch for b"},
		{"missing", "c", "1", "adapter c is not locked"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := lock.verify(tt.adapter, tt.digest)
			if (err == nil) != (tt.wantErr == "") || (err != nil && err.Error() != tt.wantErr) {
				t.Fatalf("verify() = %v, want %q", err, tt.wantErr)
			}
		})
	}
}

func TestReadWriteLock(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "adapters.lock")
	if _, err := readLock(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("readLock(missing) = %v", err)
	}
	want := lockFile{Adapters: []lockEntry{{"a", "1"}}}
	if err := writeLock(path, want); err != nil {
		t.Fatal(err)
	}
	got, err := readLock(path)
	if err != nil || len(got.Adapters) != 1 || got.Adapters[0] != want.Adapters[0] {
		t.Fatalf("readLock() = %+v, %v", got, err)
	}
	bad := filepath.Join(dir, "bad.lock")
	if err := os.WriteFile(bad, []byte("{"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := readLock(bad); err == nil {
		t.Fatal("readLock(bad json): want an error")
	}
	if _, err := fileSHA(filepath.Join(dir, "missing")); err == nil {
		t.Fatal("fileSHA(missing): want an error")
	}
}

func TestGitignoreExtra(t *testing.T) {
	tests := []struct{ name, in, want string }{
		{"empty", "", "evidence/\n*.pb\n"},
		{"both present", "evidence/\n*.pb\n", ""},
		{"missing pb", "evidence/\n", "*.pb\n"},
		{"no trailing newline", "node_modules", "\nevidence/\n*.pb\n"},
		{"present without newline", "evidence/ *.pb", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := gitignoreExtra(tt.in); got != tt.want {
				t.Fatalf("gitignoreExtra(%q) = %q, want %q", tt.in, got, tt.want)
			}
		})
	}
}

func TestEnsureGitignore(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, ".gitignore")
	if err := os.WriteFile(path, []byte("bin"), 0o644); err != nil {
		t.Fatal(err)
	}
	for range 2 { // the second call has nothing to add
		if err := ensureGitignore(path); err != nil {
			t.Fatal(err)
		}
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "bin\nevidence/\n*.pb\n" {
		t.Fatalf(".gitignore = %q", got)
	}
	if err := ensureGitignore(dir); err == nil {
		t.Fatal("ensureGitignore(a directory): want an error")
	}
	if err := appendFile(filepath.Join(dir, "missing", "f"), "x"); err == nil {
		t.Fatal("appendFile(missing): want an error")
	}
}

func TestWriteIfMissing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f")
	if wrote, err := writeIfMissing(path, "a"); !wrote || err != nil {
		t.Fatalf("first write = %v, %v", wrote, err)
	}
	if wrote, err := writeIfMissing(path, "b"); wrote || err != nil {
		t.Fatalf("second write = %v, %v", wrote, err)
	}
	if got, _ := os.ReadFile(path); string(got) != "a" {
		t.Fatalf("file %q was replaced", got)
	}
	if _, err := writeIfMissing(filepath.Join(path, "sub"), "x"); err == nil {
		t.Fatal("write under a file: want an error")
	}
}

func TestCheckCapacityRange(t *testing.T) {
	tests := []struct {
		name      string
		low, high float64
		window    time.Duration
		highLoad  bool
		wantErr   string
	}{
		{"ok", 1, 100, 20 * time.Second, false, ""},
		{"negative low", -1, 100, time.Second, false, "need 0 <= --low < --high"},
		{"high not above low", 5, 5, time.Second, false, "need 0 <= --low < --high"},
		{"zero window", 1, 10, 0, false, "--window must be positive"},
		{"high load refused", 1, 1000, time.Minute, false, "schedules up to 60000 arrivals"},
		{"high load allowed", 1, 1000, time.Minute, true, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkCapacityRange(tt.low, tt.high, tt.window, tt.highLoad)
			if (err == nil) != (tt.wantErr == "") || (err != nil && !strings.Contains(err.Error(), tt.wantErr)) {
				t.Fatalf("checkCapacityRange() = %v, want %q", err, tt.wantErr)
			}
		})
	}
}

func TestProbeVerdict(t *testing.T) {
	boom := errors.New("boom")
	tests := []struct {
		name    string
		p       capacity.ProbeRun
		want    string
		wantErr string
	}{
		{"pass", capacity.ProbeRun{}, "PASS", ""},
		{"fail", capacity.ProbeRun{Summary: run.Summary{ExitCode: 1}}, "FAIL", ""},
		{"fail with error", capacity.ProbeRun{Summary: run.Summary{ExitCode: 1}, Err: boom}, "FAIL", ""},
		{"invalid", capacity.ProbeRun{Summary: run.Summary{ExitCode: 2}}, "INVALID (generator could not keep up)", ""},
		{"tool error code", capacity.ProbeRun{Summary: run.Summary{ExitCode: 3}}, "ERROR probe ended with a tool error", "probe ended with a tool error"},
		{"error with exit 0", capacity.ProbeRun{Err: boom}, "ERROR boom", "boom"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := probeVerdict(tt.p)
			if got != tt.want {
				t.Fatalf("verdict %q, want %q", got, tt.want)
			}
			if (err == nil) != (tt.wantErr == "") || (err != nil && err.Error() != tt.wantErr) {
				t.Fatalf("err %v, want %q", err, tt.wantErr)
			}
		})
	}
}

func TestWriteKnee(t *testing.T) {
	tests := []struct {
		name string
		res  capacity.Result
		want string
	}{
		{"found", capacity.Result{Low: 50, High: 75, Knee: 50, Steps: []capacity.Step{{Rate: 50, OK: true}, {Rate: 75, OK: false}}}, "knee         50.00/s passes; 75.00/s fails\n"},
		{"all passed", capacity.Result{Low: 87.5, High: 100, Knee: 87.5, Steps: []capacity.Step{{Rate: 50, OK: true}, {Rate: 75, OK: true}, {Rate: 87.5, OK: true}}}, "knee         87.50/s passes; no probe failed up to --high 100.00/s (not probed); raise --high to find the knee\n"},
		{"none", capacity.Result{Low: 1, High: 1.5}, "knee         none: no probe passed (lowest probed 1.50/s)\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var b bytes.Buffer
			writeKnee(&b, tt.res)
			if b.String() != tt.want {
				t.Fatalf("writeKnee() = %q, want %q", b.String(), tt.want)
			}
		})
	}
}

func TestConvertImport(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "body.json"), []byte(`{"a":1}`), 0o644); err != nil {
		t.Fatal(err)
	}
	targets := "POST http://127.0.0.1:8088/x\n@body.json\n"
	got, err := convertImport("VEGETA", filepath.Join(dir, "targets.txt"), []byte(targets), importer.HAROptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, "127.0.0.1") {
		t.Fatalf("vegeta import:\n%s", got)
	}
	if _, err := convertImport("csv", "x", nil, importer.HAROptions{}); err == nil || !strings.Contains(err.Error(), "unknown format csv") {
		t.Fatalf("unknown format: %v", err)
	}
}

func TestCompareBundlesMissing(t *testing.T) {
	if _, err := compareBundles(filepath.Join(t.TempDir(), "a"), t.TempDir(), history.Options{}); err == nil {
		t.Fatal("missing baseline: want an error")
	}
}

func TestObserveFlagErrors(t *testing.T) {
	tests := []struct {
		name    string
		f       observeFlags
		wantErr string
	}{
		{"defaults", observeFlags{sampleRate: 1}, ""},
		{"negative linger", observeFlags{linger: -1}, "--metrics-linger must not be negative"},
		{"sample rate high", observeFlags{sampleRate: 2}, "--sample-rate 2: must be between 0 and 1"},
		{"sample rate negative", observeFlags{sampleRate: -0.5}, "--sample-rate -0.5: must be between 0 and 1"},
		{"header without url", observeFlags{rwHeaders: []string{"A=b"}}, "--prom-remote-write-header needs --prom-remote-write"},
		{"remote write", observeFlags{rwURL: "http://x/api/v1/write", rwHeaders: []string{"A=b"}}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := tt.f.observe("")
			if (err == nil) != (tt.wantErr == "") || (err != nil && err.Error() != tt.wantErr) {
				t.Fatalf("observe() = %v, want %q", err, tt.wantErr)
			}
		})
	}
}

func TestHuman(t *testing.T) {
	tests := map[int64]string{
		0:                               "0ns",
		999:                             "999ns",
		int64(850 * time.Microsecond):   "850us",
		int64(12300 * time.Microsecond): "12.3ms",
		int64(1250 * time.Millisecond):  "1.25s",
	}
	for ns, want := range tests {
		if got := human(ns); got != want {
			t.Errorf("human(%d) = %q, want %q", ns, got, want)
		}
	}
}

func TestListHistory(t *testing.T) {
	dir := t.TempDir()
	var b bytes.Buffer
	if err := listHistory(&b, dir); err != nil || b.String() != "empty\n" {
		t.Fatalf("empty history: %q, %v", b.String(), err)
	}
	recs := []history.Record{
		{RunID: "r1", AtUnixNano: 0, PlanDigest: "0123456789abcdef", ExitCode: 1, P99Nanos: int64(2 * time.Millisecond),
			Counters: map[string]uint64{"ops.total": 10, "ops.failed": 2}},
		{RunID: "r2", AtUnixNano: 0, Scenario: "checkout", Verdict: "PASS",
			Metrics: map[string]history.MetricStats{"http_nano": {P50Nanos: 1000, P95Nanos: 2000, P99Nanos: 3000, Count: 5, RatePerS: 2.5}}},
	}
	for _, r := range recs {
		if err := history.Append(dir, r); err != nil {
			t.Fatal(err)
		}
	}
	b.Reset()
	if err := listHistory(&b, dir); err != nil {
		t.Fatal(err)
	}
	want := "1970-01-01 00:00:00Z  FAIL     r1  plan 0123456789ab  requests=10 errors=2\n" +
		"    p99=2.0ms\n" +
		"1970-01-01 00:00:00Z  PASS     r2  checkout  requests=0 errors=0\n" +
		"    http_nano                        p50=1us p95=2us p99=3us  2.5/s  n=5 errors=0\n"
	if b.String() != want {
		t.Fatalf("listHistory =\n%q\nwant\n%q", b.String(), want)
	}
	var exit *ExitError
	if err := listHistory(&b, filepath.Join(dir, "missing")); !errors.As(err, &exit) || exit.Code != 3 {
		t.Fatalf("missing dir: %v", err)
	}
}
