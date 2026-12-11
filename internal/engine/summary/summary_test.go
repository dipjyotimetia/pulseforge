package summary_test

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/compiler"
	"github.com/dipjyotimetia/pulseforge/internal/engine/run"
	"github.com/dipjyotimetia/pulseforge/internal/engine/summary"
	"github.com/dipjyotimetia/pulseforge/internal/engine/verdict"
	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
	"google.golang.org/protobuf/proto"
)

const plan = `name: sum
seed: 1
hardEnd: 1s
allowHosts: [127.0.0.1]
scenarios:
  - name: browse
    workload: constant:20/s
    overload: Drop
    slots: 1
    inFlight: 4
    steps:
      - name: get
        op: http
        kind: get
        url: SERVER/x
        timeout: 2s
      - end: true
metrics:
  - {scenario: browse, step: get, measure: latency_nano}
thresholds:
  - {metric: 0, statistic: p99, comparison: lte, limit: LIMIT}
`

func execute(t *testing.T, limit string) (string, run.Summary) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(2 * time.Millisecond)
	}))
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	p := filepath.Join(dir, "p.yaml")
	src := strings.ReplaceAll(strings.ReplaceAll(plan, "SERVER", srv.URL), "LIMIT", limit)
	if err := os.WriteFile(p, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	pl, diags, err := compiler.Compile([]string{p}, compiler.Options{})
	if err != nil {
		t.Fatalf("%v %v", err, diags)
	}
	out := filepath.Join(dir, "evidence")
	s, err := run.Execute(context.Background(), run.Config{Plan: pl, OutDir: out, RunID: "sum-run", Gates: map[string]verdict.Gate{}})
	if err != nil {
		t.Fatal(err)
	}
	return out, s
}

// Every run writes summary.json with the contract's fields.
func TestRunWritesSummaryJSON(t *testing.T) {
	out, rs := execute(t, "5s")
	s, err := summary.Read(filepath.Join(out, summary.FileName))
	if err != nil {
		t.Fatalf("summary.json: %v", err)
	}
	if s.Run != "sum-run" || s.Verdict != "PASS" || s.ExitCode != rs.ExitCode || s.StartedAt == "" || s.DurationS <= 0 {
		t.Fatalf("header %+v", s)
	}
	m, ok := s.Metrics["browse.get.latency_nano"]
	if !ok {
		t.Fatalf("metrics %v", s.Metrics)
	}
	if m.Count == 0 || m.P99Ms <= 0 || m.P50Ms > m.P99Ms || m.MaxMs < m.P99Ms || m.RatePerS <= 0 || m.MeanMs <= 0 {
		t.Fatalf("metric %+v", m)
	}
	if s.StatusCodes["200"] != rs.Counters["ops.total"] {
		t.Fatalf("status codes %v, ops %d", s.StatusCodes, rs.Counters["ops.total"])
	}
	if len(s.Thresholds) != 1 || !s.Thresholds[0].Passed {
		t.Fatalf("thresholds %+v", s.Thresholds)
	}
	raw, _ := os.ReadFile(filepath.Join(out, summary.FileName))
	var generic map[string]any
	if err := json.Unmarshal(raw, &generic); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"schema_version", "run", "verdict", "exit_code", "started_at", "duration_s", "metrics", "counters", "status_codes", "error_classes", "thresholds", "validity"} {
		if _, ok := generic[k]; !ok {
			t.Errorf("summary.json lacks %q", k)
		}
	}
	th := generic["thresholds"].([]any)[0].(map[string]any)
	if _, ok := th["threshold_id"]; !ok {
		t.Errorf("threshold_id 0 omitted: %v", th)
	}
}

// A failing threshold fails the summary and its JUnit testcase.
func TestFailingThresholdInSummaryAndJUnit(t *testing.T) {
	out, _ := execute(t, "1us")
	s, err := summary.FromEvidenceDir(out)
	if err != nil {
		t.Fatal(err)
	}
	if s.Verdict != "FAIL" || s.ExitCode != 1 || s.Thresholds[0].Passed {
		t.Fatalf("summary %+v", s)
	}
	raw, err := summary.JUnit(s)
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Tests    int `xml:"tests,attr"`
		Failures int `xml:"failures,attr"`
		Suites   []struct {
			Cases []struct {
				Name      string    `xml:"name,attr"`
				Classname string    `xml:"classname,attr"`
				Failure   *struct{} `xml:"failure"`
			} `xml:"testcase"`
		} `xml:"testsuite"`
	}
	if err := xml.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("%v\n%s", err, raw)
	}
	var thFailed, verdictFailed, validity int
	for _, c := range doc.Suites[0].Cases {
		switch c.Classname {
		case "pulseforge.thresholds":
			if c.Failure != nil && strings.Contains(c.Name, "browse.get.latency_nano p99") {
				thFailed++
			}
		case "pulseforge.run":
			if c.Failure != nil {
				verdictFailed++
			}
		case "pulseforge.validity":
			validity++
		}
	}
	_ = validity
	if thFailed != 1 || verdictFailed != 1 || doc.Failures < 2 || doc.Tests != len(doc.Suites[0].Cases) {
		t.Fatalf("junit: %s", raw)
	}
	path := filepath.Join(t.TempDir(), "sub", "junit.xml")
	if err := summary.WriteJUnit(path, s); err != nil {
		t.Fatal(err)
	}
}

// A merged fleet directory (counters.json, histograms, the controller's
// evidence/v0 summary.json) yields the same contract; a failed validity
// record makes it INVALID.
func TestFromMergedDir(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "fleet-run", "merged")
	if err := os.MkdirAll(filepath.Join(dir, "histograms"), 0o755); err != nil {
		t.Fatal(err)
	}
	counters := map[string]uint64{"ops.total": 4, "ops.failed": 1, "ops.failed.timeout": 1, "ops.status.200": 3, "s.get.latency_nano.total": 4, "s.get.latency_nano.errors": 1}
	raw, _ := json.Marshal(counters)
	_ = os.WriteFile(filepath.Join(dir, "counters.json"), raw, 0o644)
	h := iev.NewLatencyHistogram()
	for _, ms := range []int64{10, 20, 30} {
		_ = h.RecordValue(ms * 1e6)
	}
	msg, err := iev.ToProto("s.get.latency_nano", h)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := proto.Marshal(msg)
	_ = os.WriteFile(filepath.Join(dir, "histograms", "s.get.latency_nano.pb"), b, 0o644)
	_ = os.WriteFile(filepath.Join(dir, "summary.json"), []byte(`{"schema_version":"evidence/v0","exit_code":2,"invalid":true,"objective_fail":false,
		"validity":[{"signal":"worker_lost","observed":1,"comparison":"eq"}],"objectives":[{"metric_key":"s.get.latency_nano","statistic":"p99","observed":30,"limit":100,"comparison":"lte","passed":true}]}`), 0o644)
	s, err := summary.FromEvidenceDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if s.Run != "fleet-run" || s.Verdict != "INVALID" || s.ExitCode != 2 {
		t.Fatalf("header %+v", s)
	}
	m := s.Metrics["s.get.latency_nano"]
	if m.Count != 4 || m.Errors != 1 || m.P50Ms < 19 || m.P50Ms > 21 {
		t.Fatalf("metric %+v", m)
	}
	if s.ErrorClasses["timeout"] != 1 || s.StatusCodes["200"] != 3 {
		t.Fatalf("classes %v codes %v", s.ErrorClasses, s.StatusCodes)
	}
	if len(s.Validity) != 1 || s.Validity[0].Passed || len(s.Thresholds) != 1 || !s.Thresholds[0].Passed {
		t.Fatalf("records %+v %+v", s.Validity, s.Thresholds)
	}
	// Writing over the controller's file and reading again is stable.
	if err := summary.Write(dir, s); err != nil {
		t.Fatal(err)
	}
	again, err := summary.FromEvidenceDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if again.Verdict != "INVALID" || len(again.Validity) != 1 || again.Metrics["s.get.latency_nano"].Count != 4 {
		t.Fatalf("re-read %+v", again)
	}
}

// Without any verdict record or exit code the summary fails closed.
func TestFromDirWithoutVerdictIsInvalid(t *testing.T) {
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "counters.json"), []byte(`{"ops.total":1}`), 0o644)
	s, err := summary.FromEvidenceDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if s.Verdict != "INVALID" || s.ExitCode != 2 {
		t.Fatalf("verdict %s exit %d", s.Verdict, s.ExitCode)
	}
	if _, err := summary.FromEvidenceDir(t.TempDir()); err == nil {
		t.Fatal("empty dir accepted")
	}
}
