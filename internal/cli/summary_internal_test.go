package cli

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/compiler"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
	"github.com/dipjyotimetia/typhon/internal/history"
)

func TestWriteHuman(t *testing.T) {
	h := hdr.New(1, int64(time.Hour), 3)
	for _, v := range []int64{1000, 2000, 3000} {
		if err := h.RecordValue(v); err != nil {
			t.Fatal(err)
		}
	}
	s := run.Summary{
		ExitCode: 2, Dispatched: 4, Completed: 2, Failed: 1, Interrupted: 1, Duration: 2 * time.Second,
		Counters: map[string]uint64{
			"ops.total": 4, "ops.failed": 1, "missed": 2, "scheduled": 6, "arrivals.truncated": 1,
			"ops.failed.timeout": 1, "ops.status.200": 3, "ops.status.500": 1,
		},
		Histograms: map[string]*hdr.Histogram{"http_nano": h, "empty_nano": hdr.New(1, 10, 1), "nil_nano": nil},
		Report: verdict.Report{
			Validity:   []evidencev0.ValidityRecord{{Signal: "missed", Observed: 2, Comparison: "lte", Limit: 0}, {Signal: "ok", Passed: true}},
			Objectives: []evidencev0.ObjectiveRecord{{MetricKey: "http_nano", Statistic: "p99", Observed: 3000, Comparison: "lte", Limit: 1000}},
		},
	}
	var b bytes.Buffer
	writeHuman(&b, s)
	want := "\n" +
		"verdict      INVALID (the evidence cannot vouch for the load; see the invalid lines)\n" +
		"journeys     4 started, 2 completed, 1 failed, 1 interrupted\n" +
		"requests     4 in 2s (2.0/s), 1 failed (25.00%)\n" +
		"arrivals     6 scheduled, 2 missed, 1 never scheduled (budget)\n" +
		"op errors    timeout=1\n" +
		"status       200=3, 500=1\n" +
		"http_nano    n=3 p50=2µs p90=3µs p95=3µs p99=3µs max=3µs\n" +
		"invalid      missed observed 2, limit lte 0\n" +
		"failed       http_nano p99 observed 3000, limit lte 1000\n"
	if b.String() != want {
		t.Fatalf("writeHuman =\n%s\nwant\n%s", b.String(), want)
	}
}

// The short form keeps run-wide phase lines and drops per-step ones, which
// would add a line per phase and step.
func TestWriteHumanPhases(t *testing.T) {
	h := hdr.New(1, int64(time.Hour), 3)
	if err := h.RecordValue(2000); err != nil {
		t.Fatal(err)
	}
	s := run.Summary{ExitCode: 0, Histograms: map[string]*hdr.Histogram{
		"phase_nano:waiting": h, "phase_nano:waiting:shop/pay": h, "phase_nano:connect:shop/pay": h,
	}}
	var b bytes.Buffer
	writeHuman(&b, s)
	if !strings.Contains(b.String(), "phase_nano:waiting n=1 p50=2µs") || strings.Contains(b.String(), "shop/pay") {
		t.Fatalf("writeHuman =\n%s", b.String())
	}
}

func TestWriteHumanEmptyRun(t *testing.T) {
	var b bytes.Buffer
	writeHuman(&b, run.Summary{ExitCode: 3})
	want := "\nverdict      ERROR\njourneys     0 started, 0 completed, 0 failed, 0 interrupted\nrequests     0 in 0s (0.0/s), 0 failed (0.00%)\n"
	if b.String() != want {
		t.Fatalf("writeHuman =\n%q\nwant\n%q", b.String(), want)
	}
}

func TestPrintRunSummaryFallsBack(t *testing.T) {
	var b bytes.Buffer
	printRunSummary(&b, filepath.Join(t.TempDir(), "missing"), run.Summary{ExitCode: 0}, time.Second)
	if !strings.Contains(b.String(), "verdict      PASS") {
		t.Fatalf("no short summary: %q", b.String())
	}
}

func TestRunIDOf(t *testing.T) {
	if got := runIDOf(run.Summary{RunID: "r", BundleDir: "d"}); got != "r" {
		t.Fatalf("runIDOf = %q", got)
	}
	if got := runIDOf(run.Summary{BundleDir: "d"}); got != "d" {
		t.Fatalf("runIDOf without id = %q", got)
	}
}

func TestDiagSummary(t *testing.T) {
	base := errors.New("base")
	tests := []struct {
		name  string
		diags []compiler.Diagnostic
		want  string
	}{
		{"none", nil, "base"},
		{"one", []compiler.Diagnostic{{}}, "1 problem in the scenario"},
		{"many", []compiler.Diagnostic{{}, {}, {}}, "3 problems in the scenario"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := diagSummary(tt.diags, base).Error(); got != tt.want {
				t.Fatalf("diagSummary() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestWarnHooks(t *testing.T) {
	var b bytes.Buffer
	warnHooks(&b, &planv0.Plan{}, "typhon controller")
	if b.Len() != 0 {
		t.Fatalf("warned without hooks: %q", b.String())
	}
	warnHooks(&b, &planv0.Plan{DataSources: []*planv0.DataSource{{Format: "hook", SelectionMode: "setup"}, {Format: "csv"}, {Format: "hook", SelectionMode: "teardown"}}}, "typhon controller")
	if !strings.Contains(b.String(), "declares 2 hook(s)") {
		t.Fatalf("warnHooks = %q", b.String())
	}
}

func TestCheckOutDir(t *testing.T) {
	mk := func(t *testing.T, files ...string) string {
		t.Helper()
		dir := t.TempDir()
		for _, f := range files {
			p := filepath.Join(dir, f)
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, nil, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		return dir
	}
	tests := []struct {
		name    string
		dir     func(t *testing.T) string
		force   bool
		wantErr string
	}{
		{"missing", func(t *testing.T) string { return filepath.Join(t.TempDir(), "new") }, false, ""},
		{"empty", func(t *testing.T) string { return mk(t) }, false, ""},
		{"a file", func(t *testing.T) string { return filepath.Join(mk(t, "f"), "f") }, false, "exists and is not a directory"},
		{"not empty", func(t *testing.T) string { return mk(t, "x") }, false, "is not empty; pass --force"},
		{"empty manifest with force", func(t *testing.T) string { return mk(t, "manifest.json", "counters.bin") }, true, "not typhon evidence"},
		{"empty probe manifests with force", func(t *testing.T) string { return mk(t, "probe-01/manifest.json", "probe-02/manifest.json") }, true, "not typhon evidence"},
		{"user files with force", func(t *testing.T) string { return mk(t, "notes.txt") }, true, "not typhon evidence"},
		{"dir without manifest with force", func(t *testing.T) string { return mk(t, "probe-01/manifest.json", "other/x") }, true, "not typhon evidence"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkOutDir(tt.dir(t), tt.force)
			if (err == nil) != (tt.wantErr == "") || (err != nil && !strings.Contains(err.Error(), tt.wantErr)) {
				t.Fatalf("checkOutDir() = %v, want %q", err, tt.wantErr)
			}
			if err != nil {
				var exit *ExitError
				if !errors.As(err, &exit) || exit.Code != 3 {
					t.Fatalf("error %v is not exit 3", err)
				}
			}
		})
	}
}

func TestWriteHTMLReportMissingBundle(t *testing.T) {
	err := writeHTMLReport(filepath.Join(t.TempDir(), "missing"), filepath.Join(t.TempDir(), "r.html"), time.Second)
	if err == nil || !strings.HasPrefix(err.Error(), "html report: ") {
		t.Fatalf("writeHTMLReport() = %v", err)
	}
}

func TestVersionCommand(t *testing.T) {
	oldCommit, oldDate := Commit, Date
	t.Cleanup(func() { Commit, Date = oldCommit, oldDate })
	tests := []struct {
		name, commit, date, want string
	}{
		{"plain", "", "", "typhon " + version() + " "},
		{"commit", "abc", "", "typhon " + version() + " (abc) "},
		{"commit and date", "abc", "2026-01-01", "typhon " + version() + " (abc, 2026-01-01) "},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			Commit, Date = tt.commit, tt.date
			var out, errb bytes.Buffer
			if code := execute(t.Context(), []string{"version"}, &out, &errb); code != 0 {
				t.Fatalf("code %d: %s", code, errb.String())
			}
			if !strings.HasPrefix(out.String(), tt.want) {
				t.Fatalf("version = %q, want prefix %q", out.String(), tt.want)
			}
		})
	}
}

func TestReportCommandMissingBundle(t *testing.T) {
	var out, errb bytes.Buffer
	if code := execute(t.Context(), []string{"report", filepath.Join(t.TempDir(), "missing")}, &out, &errb); code != 3 {
		t.Fatalf("code %d", code)
	}
}

func TestInvalidGateArguments(t *testing.T) {
	for _, arg := range []string{"started=lte:NaN", "started=lt:+Inf", "started=gt:-Inf", "ops.status.abc=lte:0", "ops.failed.timout=lte:0", "missed_arrival.dropp=lte:0"} {
		if _, err := parseGates([]string{arg}); err == nil {
			t.Errorf("accepted %s", arg)
		}
	}
}

func TestHistoryWorstStepIgnoresGeneratorTiming(t *testing.T) {
	dir := t.TempDir()
	s := run.Summary{RunID: "deterministic", Duration: 2 * time.Second, Histograms: map[string]*hdr.Histogram{}, Counters: map[string]uint64{"s.pay.ttfb_nano.total": 6, "s.pay.ttfb_nano.errors": 6}}
	for key, ms := range map[string]int64{"s.alpha.latency_nano": 2, "s.zulu.latency_nano": 30, "queue_wait_nano": 100, "scheduler_lag_nano": 120} {
		h := hdr.New(1, int64(time.Hour), 3)
		if err := h.RecordValue(ms * int64(time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		s.Histograms[key] = h
	}
	if err := appendHistory(dir, &planv0.Plan{}, s); err != nil {
		t.Fatal(err)
	}
	recs, err := history.List(dir)
	if err != nil || len(recs) != 1 {
		t.Fatalf("history %v %v", recs, err)
	}
	rec := recs[0]
	m := rec.Metrics["s.pay.ttfb_nano"]
	if len(rec.Metrics) != 3 || rec.P99Nanos != s.Histograms["s.zulu.latency_nano"].ValueAtPercentile(99) || !m.NoSamples || m.Count != 6 || m.Errors != 6 || m.RatePerS != 3 {
		t.Fatalf("unexpected history %+v", rec)
	}
	var out bytes.Buffer
	if err := listHistory(&out, dir); err != nil || !strings.Contains(out.String(), "no latency samples") {
		t.Fatalf("list: %s %v", out.String(), err)
	}
}
