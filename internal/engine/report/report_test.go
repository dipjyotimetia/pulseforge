package report

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/bundle"
	"github.com/dipjyotimetia/typhon/internal/engine/summary"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
	"google.golang.org/protobuf/proto"
)

const step = "browse.list.latency_nano"

func hist(vals ...int64) *hdr.Histogram {
	h := iev.NewLatencyHistogram()
	for _, v := range vals {
		_ = h.RecordValue(v)
	}
	return h
}

// packedHist is hist as an interval holds it.
func packedHist(vals ...int64) *hdr.PackedHistogram {
	p := iev.NewPackedHistogram()
	for _, v := range vals {
		_ = p.RecordValue(v)
	}
	return p
}

// writeRun writes a single-run bundle with three 10s intervals.
func writeRun(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "ev")
	start := time.Unix(1_700_000_000, 0)
	totals := map[string]uint64{}
	total := iev.NewLatencyHistogram()
	var ivs []*evidencev0.IntervalSnapshot
	for i := range 3 {
		c := map[string]uint64{"ops.total": 100, "ops.failed": uint64(i), "ops.status.200": 100 - uint64(i), step + ".total": 100, step: 100,
			"journeys.browse.completed": 99, "journeys.browse.failed": 1, "bytes.sent": 10_000, "bytes.received": 250_000,
			"in_flight": 4 + uint64(i), "vus": 10, "active.browse": 4 + uint64(i), "checks.status ok.total": 100, "checks.status ok.pass": 100 - uint64(i),
			"checks.total": 100, "checks.pass": 100 - uint64(i)}
		if i > 0 {
			c["ops.status.503"] = uint64(i)
			c["ops.failed.http_status"] = uint64(i)
			c[step+".errors"] = uint64(i)
		}
		h := iev.NewLatencyHistogram()
		for j := range 100 {
			v := int64(5_000_000 + j*400_000 + i*20_000_000) // 5ms..
			_ = h.RecordValue(v)
			_ = total.RecordValue(v)
		}
		msg, err := iev.ToProto(step, h)
		if err != nil {
			t.Fatal(err)
		}
		for k, v := range c {
			totals[k] += v
		}
		ivs = append(ivs, &evidencev0.IntervalSnapshot{
			StartUnixNano: start.Add(time.Duration(i) * 10 * time.Second).UnixNano(),
			EndUnixNano:   start.Add(time.Duration(i+1) * 10 * time.Second).UnixNano(),
			Counters:      &evidencev0.Counters{Values: c},
			Histograms:    []*evidencev0.Histogram{msg},
		})
	}
	err := bundle.Write(dir, bundle.Files{
		RunID:         "run-test",
		Plan:          &planv0.Plan{Header: &planv0.Header{Name: "shop"}, Metrics: []*planv0.MetricDef{{Scenario: "browse", Step: "list", Measure: "latency_nano"}}},
		StartUnixNano: start.UnixNano(),
		EndUnixNano:   start.Add(30 * time.Second).UnixNano(),
		WorkerIDs:     []string{"local"},
		Counters:      totals,
		Intervals:     ivs,
		Histograms:    map[string]*hdr.Histogram{step: total, "scheduler_lag_nano": hist(100_000, 2_500_000), "journey_nano:browse": hist(10_000_000, 20_000_000, 90_000_000)},
		Journeys:      &evidencev0.JourneyOutcomes{JourneysStarted: 300, JourneysCompleted: 297, JourneysFailed: 3},
		Validity: []evidencev0.ValidityRecord{
			{Signal: "p99_scheduler_lag", Observed: 2_725_887, Limit: 2_000_000, Comparison: "lte", Passed: false},
			{Signal: "missed_arrival_rate", Observed: 0.0004, Limit: 0.001, Comparison: "lte", Passed: true},
		},
		Objectives: []evidencev0.ObjectiveRecord{
			{MetricKey: step + "@5s..", Statistic: "p99", Observed: 123_600_895, Limit: 250_000_000, Comparison: "lte", Passed: true},
			{ThresholdId: 1, MetricKey: step, Statistic: "error_rate", Observed: 0.0666, Limit: 0.05, Comparison: "lte"},
		},
		RunInfo: map[string]any{"exit_code": 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

func render(t *testing.T, dir string) string {
	t.Helper()
	var buf bytes.Buffer
	if err := WriteHTML(dir, &buf, Options{Now: time.Unix(1_700_000_100, 0)}); err != nil {
		t.Fatal(err)
	}
	return buf.String()
}

func TestHTMLReportSingleRun(t *testing.T) {
	out := render(t, writeRun(t))
	for _, want := range []string{
		`<table id="steps"`,        // per-step table
		`<b class="mono">list</b>`, // the step row
		`id="throughput-svg"`,      // over-time charts, drawn server-side
		`id="latency-svg"`,         //
		`id="status-svg"`,          //
		`id="errors-svg"`,          //
		`id="journeys-svg"`,        //
		`id="bytes-svg"`,           //
		`id="conc-svg"`,            // load vs response
		`id="lag-svg"`,             // correctness
		`id="step-0-svg"`,          // per-step small multiple
		`id="dist-all-spectrum"`,   // percentile spectrum
		`id="dist-0-hist"`,         // per-step histogram
		`<table id="scenarios"`,    //
		`INVALID`,                  // the verdict banner
		`Scheduler lag p99 was 2.73 ms, limit ≤ 2 ms`, // the reason, in words
		`browse / list error rate was 6.66%, limit ≤ 5%`,
		`journeys failed`,        // failed journeys are a reason too
		`≤ 250 ms`,               // objective limit in ms
		`browse / list, from 5s`, // a windowed threshold, readable
		`http_status`,            // error classes
		`APDEX`,
		`status ok`,       // checks
		`Data received`,   // bytes
		`Peak in flight`,  // gauges
		`Not trustworthy`, // correctness verdict
		`p99 ≤ 250 ms`,    // objective drawn on the step chart
		// Long objective and validity labels wrap, so the Result column
		// stays inside its card at 1440 px.
		`<td class="l wrap" title=`,
		`td.wrap { white-space: normal;`,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("report lacks %q", want)
		}
	}
	if regexp.MustCompile(`\d[eE][+-]?\d`).MatchString(stripTags(out)) {
		t.Errorf("report text has scientific notation: %q", regexp.MustCompile(`.{20}\d[eE][+-]?\d.{20}`).FindString(stripTags(out)))
	}
	if strings.Contains(out, "2725887") || strings.Contains(out, "123600895") {
		t.Error("report shows raw nanoseconds")
	}
	if n := strings.Count(out, "<svg"); n < 10 {
		t.Errorf("want at least 10 charts, got %d", n)
	}
}

// The page is one self-contained file: a strict CSP, no external URL,
// and themes for light, dark and print.
func TestHTMLSelfContained(t *testing.T) {
	out := render(t, writeRun(t))
	if !strings.Contains(out, `<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; img-src data:">`) {
		t.Error("report lacks the CSP meta tag")
	}
	if m := regexp.MustCompile(`https?://[^\s"'<]*`).FindString(out); m != "" {
		t.Errorf("report references an external URL: %s", m)
	}
	if regexp.MustCompile(`(src|href)="[^#"]|@import|url\((?:[^#)])`).MatchString(out) {
		t.Error("report loads an external resource")
	}
	for _, want := range []string{`@media (prefers-color-scheme: dark)`, `:root[data-theme="dark"]`, `@media print`, `id="theme-toggle"`, `<script type="application/json" id="pf-data">`} {
		if !strings.Contains(out, want) {
			t.Errorf("report lacks %q", want)
		}
	}
	// The chart data parses as JSON.
	m := regexp.MustCompile(`(?s)<script type="application/json" id="pf-data">(.*?)</script>`).FindStringSubmatch(out)
	if m == nil {
		t.Fatal("no chart data")
	}
	var data struct {
		XS     []float64                  `json:"xs"`
		Charts map[string]json.RawMessage `json:"charts"`
	}
	if err := json.Unmarshal([]byte(m[1]), &data); err != nil {
		t.Fatalf("chart data: %v", err)
	}
	if len(data.XS) != 3 || data.Charts["throughput-svg"] == nil {
		t.Errorf("chart data: %d xs, charts %v", len(data.XS), len(data.Charts))
	}
}

func stripTags(s string) string {
	s = regexp.MustCompile(`(?s)<style>.*?</style>`).ReplaceAllString(s, "")
	s = regexp.MustCompile(`(?s)<script.*?</script>`).ReplaceAllString(s, "")
	s = regexp.MustCompile(`(?s)<[^>]*>`).ReplaceAllString(s, " ")
	return s
}

// A controller's merged directory from before merged intervals existed has
// counters.json, histograms and summary.json, no validity.json: the report
// (and its verdict) must still load. It used to fail on validity.json.
func TestHTMLReportFleetDir(t *testing.T) {
	root := t.TempDir()
	merged := filepath.Join(root, "run-7", "merged")
	if err := os.MkdirAll(filepath.Join(merged, "histograms"), 0o755); err != nil {
		t.Fatal(err)
	}
	write := func(name string, v any) {
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(merged, name), raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("counters.json", map[string]uint64{"ops.total": 1000, "ops.failed": 10, step + ".total": 1000, step + ".errors": 10})
	write("summary.json", map[string]any{"schema_version": "evidence/v0", "exit_code": 1, "objective_fail": true,
		"validity":   []map[string]any{{"signal": "worker_failover", "observed": 0, "limit": 0, "comparison": "lte", "passed": true}},
		"objectives": []map[string]any{{"metric_key": step, "statistic": "p95", "observed": 3.2e8, "limit": 2.5e8, "comparison": "lte"}}})
	write("fleet.json", map[string]any{"workers": []string{"w-1", "w-2"}, "failovers": 1,
		"clock":      map[string]any{"w-1": map[string]any{"measured": true, "offset_nano": 1_500_000, "rtt_nano": 400_000}},
		"per_worker": map[string]any{"w-1": map[string]any{"uploaded": true, "requests": 600, "errors": 4, "p99_nano": 310_000_000}, "w-2": map[string]any{"uploaded": true, "requests": 400, "errors": 6}}})
	msg, err := iev.ToProto(step, hist(200_000_000, 320_000_000))
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := proto.Marshal(msg)
	if err := os.WriteFile(filepath.Join(merged, "histograms", step+".pb"), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	rep, err := LoadVerdict(filepath.Join(root, "run-7"))
	if err != nil {
		t.Fatal(err)
	}
	if rep.ExitCode != 1 || !rep.ObjectiveFail {
		t.Fatalf("verdict %+v, want exit 1 objective failure", rep)
	}
	out := render(t, filepath.Join(root, "run-7"))
	for _, want := range []string{`<table id="workers"`, `w-1`, `&#43;1.5 ms`, `310 ms`, `≤ 250 ms`, `FAIL`, `run-7`,
		`browse / list p95 was 320 ms, limit ≤ 250 ms.`, `1 worker failed over`, `class="segbar"`, `60%`,
		// An uneven split is not, by itself, a worker that fell behind.
		`An uneven split alone is not a problem`} {
		if !strings.Contains(out, want) {
			t.Errorf("fleet report lacks %q", want)
		}
	}
	if strings.Contains(out, "An even split means every worker kept up") {
		t.Error("load balance still reads an uneven split as a worker falling behind")
	}
}

// Per-worker throughput over time comes from the merged intervals'
// worker:<id>:ops.total counters.
func TestWorkerChart(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	ev := &Evidence{Fleet: true, Start: start, Counters: map[string]uint64{}, Histograms: map[string]*hdr.Histogram{},
		Workers: []Worker{{ID: "a", Uploaded: true}, {ID: "b", Uploaded: true}}}
	for i := range 4 {
		ev.Intervals = append(ev.Intervals, Interval{Start: start.Add(time.Duration(i) * time.Second), End: start.Add(time.Duration(i+1) * time.Second),
			Counters: map[string]uint64{"worker:a:ops.total": 10, "worker:b:ops.total": uint64(5 * i)}})
	}
	tl := newTimeline(ev, MaxPoints)
	cs := newChartSet(tl)
	c := workerChart(ev, tl, cs)
	if !strings.Contains(string(c.SVG), `id="worker-rps-svg"`) || len(cs.data["worker-rps-svg"].Series) != 2 {
		t.Fatalf("worker chart: %s", c.SVG)
	}
}

func TestFormatHasNoScientificNotation(t *testing.T) {
	for _, v := range []float64{1e-9, 3.2e8, 2.725887e6, 1e15, 0.5} {
		for _, s := range []string{fmtMs(v), fmtNum(v), fmtPct(v), fmtRate(v), niceTick(v), compact(v), fmtBytes(v)} {
			if strings.ContainsAny(s, "eE") {
				t.Errorf("%v formats as %q", v, s)
			}
		}
	}
	if got := fmtMs(2_725_887); got != "2.73 ms" {
		t.Errorf("fmtMs = %q", got)
	}
}

func TestApdex(t *testing.T) {
	h := hist(100_000_000, 200_000_000, 1_000_000_000, 3_000_000_000) // 2 satisfied, 1 tolerating, 1 frustrated at T=500ms
	if got := apdex(h, nil, 500*time.Millisecond, 0, 4); got < 0.62 || got > 0.63 {
		t.Errorf("apdex = %v, want 0.625", got)
	}
	if got := apdex(h, nil, 500*time.Millisecond, 2, 4); got < 0.31 || got > 0.32 {
		t.Errorf("apdex with half failed = %v, want 0.3125", got)
	}
}

// A previous summary/v1 uses thresholds, whereas evidence/v0 uses objectives.
// A partial set of raw records must not erase the other set during regeneration.
func TestRegeneratedReportsAgree(t *testing.T) {
	dir := t.TempDir()
	for name, doc := range map[string]string{
		"summary.json":  `{"schema_version":"summary/v1","run":"checkout","exit_code":0,"duration_s":2,"thresholds":[{"metric_key":"checks.payment","statistic":"rate","observed":0.5,"comparison":"gte","limit":1,"passed":false}]}`,
		"validity.json": `[{"signal":"socket_errors","comparison":"lte","limit":0,"observed":1,"passed":false}]`,
		"counters.json": `{"ops.total":4,"ops.failed":4,"shop.pay.ttfb_nano.total":4,"shop.pay.ttfb_nano.errors":4,"checks.payment.total":4,"checks.payment.pass":2}`,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(doc), 0600); err != nil {
			t.Fatal(err)
		}
	}
	rep, err := LoadVerdict(dir)
	if err != nil || rep.ExitCode != 2 || !rep.Invalid || !rep.ObjectiveFail || len(rep.Objectives) != 1 {
		t.Fatalf("report %v, err %v", rep, err)
	}
	s, err := summary.FromEvidenceDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	m := s.Metrics["shop.pay.ttfb_nano"]
	if !m.NoSamples || m.Count != 4 || m.Errors != 4 || m.RatePerS != 2 || len(s.Metrics) != 1 || s.ExitCode != rep.ExitCode || len(s.Thresholds) != 1 {
		t.Fatalf("summary %+v", s)
	}
	xml, err := summary.JUnit(s)
	if err != nil || !bytes.Contains(xml, []byte(`failures="3"`)) {
		t.Fatalf("JUnit %s %v", xml, err)
	}
	var text, html bytes.Buffer
	if err := WriteTextDir(dir, &text, TextOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := WriteHTML(dir, &html, Options{}); err != nil {
		t.Fatal(err)
	}
	for _, output := range []string{text.String(), html.String()} {
		if !strings.Contains(output, "payment") || !strings.Contains(output, "INVALID") {
			t.Errorf("missing threshold or invalid verdict in report")
		}
	}
}
