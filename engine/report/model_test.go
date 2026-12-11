package report

import (
	"bytes"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
)

func TestStepAndScenarioAggregation(t *testing.T) {
	ev := &Evidence{
		Plan: &planv0.Plan{Metrics: []*planv0.MetricDef{{Scenario: "shop", Step: "pay", Measure: "latency_nano"}, {Scenario: "browse", Step: "home", Measure: "latency_nano"}}},
		Counters: map[string]uint64{
			"shop.pay.latency_nano.total": 10, "shop.pay.latency_nano.errors": 2,
			"browse.home.latency_nano.total":         30,
			"browse.L31_http_get.latency_nano.total": 5, "browse.L31_http_get.latency_nano.errors": 5, // every op failed: no histogram
			"journeys.shop.completed": 8, "journeys.shop.failed": 2,
			"journeys.browse.completed": 30, "journeys.browse.interrupted": 1,
		},
		Histograms: map[string]*hdr.Histogram{
			"shop.pay.latency_nano":         hist(1e6, 2e6),
			"browse.home.latency_nano":      hist(3e6),
			"browse.home.latency_nano@5s..": hist(3e6), // windowed view: not a step
			"journey_nano:shop":             hist(5e6, 9e6),
			"scheduler_lag_nano":            hist(1e3),
			"queue_wait_nano":               hist(1e3),
		},
	}
	steps := stepStats(ev, stepKeys(ev))
	var got []string
	for _, s := range steps {
		got = append(got, s.label()+"="+strconv.FormatUint(s.count, 10)+"/"+strconv.FormatUint(s.errs, 10))
	}
	want := "shop / pay=10/2,browse / home=30/0,browse / L31_http_get=5/5"
	if strings.Join(got, ",") != want {
		t.Fatalf("steps %v, want %s (plan order, then by name; no windowed or generator series)", got, want)
	}
	scen := scenarioStats(ev, steps)
	if len(scen) != 2 || scen[0].Name != "shop" || scen[1].Name != "browse" {
		t.Fatalf("scenarios %+v", scen)
	}
	tests := []struct {
		s                                       scenarioStat
		started, failed, interrupted, req, errs uint64
		steps                                   int
		dur                                     bool
	}{
		{scen[0], 10, 2, 0, 10, 2, 1, true},
		{scen[1], 31, 0, 1, 35, 5, 2, false},
	}
	for _, tt := range tests {
		s := tt.s
		if s.started() != tt.started || s.Failed != tt.failed || s.Interrupted != tt.interrupted || s.Requests != tt.req || s.Errors != tt.errs || s.Steps != tt.steps || (s.Duration != nil) != tt.dur {
			t.Errorf("%s: %+v", s.Name, s)
		}
	}
	if j := journeyTotals(ev); j.Started != 41 || j.Failed != 2 || j.Interrupted != 1 {
		t.Errorf("journey totals %+v", j)
	}
}

func TestSpectrumPoints(t *testing.T) {
	h := hdrOf(t, 10_000, func(i int) int64 { return int64(1e6 + i*1000) })
	ps := spectrumPoints(h, 100)
	if len(ps) < 100 {
		t.Fatalf("%d points", len(ps))
	}
	if ps[0].X != 0 {
		t.Errorf("first x %v, want 0", ps[0].X)
	}
	// 10,000 samples resolve up to 99.99% (x = 4) and no further.
	if last := ps[len(ps)-1]; math.Abs(last.X-4) > 1e-9 || last.Y > float64(h.Max())/1e6 || last.Y < float64(h.ValueAtPercentile(99.98))/1e6 {
		t.Errorf("last point %+v, want x 4 at p99.99 (max %v)", last, float64(h.Max())/1e6)
	}
	for i := 1; i < len(ps); i++ {
		if ps[i].Y < ps[i-1].Y || ps[i].X < ps[i-1].X {
			t.Fatalf("not monotonic at %d: %+v %+v", i, ps[i-1], ps[i])
		}
	}
	for _, tt := range []struct{ p, x float64 }{{0, 0}, {90, 1}, {99, 2}, {99.9, 3}, {99.999, 5}} {
		if got := spectrumX(tt.p); math.Abs(got-tt.x) > 1e-9 {
			t.Errorf("spectrumX(%v) = %v, want %v", tt.p, got, tt.x)
		}
		if got := spectrumP(tt.x); math.Abs(got-tt.p) > 1e-9 {
			t.Errorf("spectrumP(%v) = %v, want %v", tt.x, got, tt.p)
		}
	}
	if spectrumPoints(nil, 10) != nil || spectrumPoints(hist(), 10) != nil {
		t.Error("empty histogram has points")
	}
	bins := latencyBins(h, 20)
	var n int64
	for _, b := range bins {
		n += b.Count
	}
	if len(bins) != 20 || n != h.TotalCount() {
		t.Errorf("bins %d hold %d of %d", len(bins), n, h.TotalCount())
	}
}

func hdrOf(t *testing.T, n int, v func(int) int64) *hdr.Histogram {
	t.Helper()
	h := hist()
	for i := 0; i < n; i++ {
		if err := h.RecordValue(v(i)); err != nil {
			t.Fatal(err)
		}
	}
	return h
}

var viewBoxRE = regexp.MustCompile(`<svg class="([^"]*)" id="[^"]*" viewBox="0 0 ([\d.]+) ([\d.]+)" width="([\d.]+)" height="([\d.]+)" style="max-width:(\d+)px"`)

// Every chart has a viewBox, a small intrinsic size and a max width near
// it, so on a wide page its text never blows up (the old per-step charts
// rendered at a huge scale).
func TestChartSVGSize(t *testing.T) {
	out := render(t, writeRun(t))
	ms := viewBoxRE.FindAllStringSubmatch(out, -1)
	if len(ms) < 10 {
		t.Fatalf("found %d sized charts", len(ms))
	}
	if n := strings.Count(out, `<svg class="chart`); n != len(ms) {
		t.Errorf("%d charts, %d with a viewBox and size", n, len(ms))
	}
	for _, m := range ms {
		w, _ := strconv.ParseFloat(m[2], 64)
		h, _ := strconv.ParseFloat(m[3], 64)
		maxW, _ := strconv.ParseFloat(m[6], 64)
		if w < 200 || w > 1300 || h < 100 || h > 400 || w/h < 1.5 || w/h > 10 {
			t.Errorf("%s: viewBox %vx%v", m[1], w, h)
		}
		if m[4] != m[2] || m[5] != m[3] || maxW > w*1.3 {
			t.Errorf("%s: size %s x %s, max-width %v for viewBox %v", m[1], m[4], m[5], maxW, w)
		}
	}
}

func TestNiceScaleCoversMax(t *testing.T) {
	for _, max := range []float64{0.003, 0.7, 1, 7.3, 99, 1234, 5e6} {
		top, step := niceScale(max, 4)
		if top < max || step <= 0 || top/step > 8 {
			t.Errorf("niceScale(%v) = %v, %v", max, top, step)
		}
	}
}

// Older evidence holds only counters: the report and text summary still
// render, saying what is missing instead of failing.
func TestMinimalEvidence(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "counters.json"), []byte(`{"ops.total": 10}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "summary.json"), []byte(`{"exit_code": 0, "validity": [], "objectives": []}`), 0o644); err != nil {
		t.Fatal(err)
	}
	out := render(t, dir)
	for _, want := range []string{"PASS", "fewer than two intervals", "No per-step latency", "Not verified", "No thresholds were declared"} {
		if !strings.Contains(out, want) {
			t.Errorf("minimal report lacks %q", want)
		}
	}
	var buf bytes.Buffer
	if err := WriteTextDir(dir, &buf, TextOptions{}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "PASS") {
		t.Errorf("text summary: %s", buf.String())
	}
}

func TestVerdictHeadline(t *testing.T) {
	ev := &Evidence{Counters: map[string]uint64{"journeys.shop.completed": 585, "journeys.shop.failed": 415, "journey.failed.op_failed": 415, "journey.failed.op_failed@pay": 400},
		Histograms: map[string]*hdr.Histogram{}}
	ev.Report.ExitCode = 1
	ev.Report.Objectives = []evidencev0.ObjectiveRecord{{MetricKey: "shop.pay.latency_nano", Statistic: "p95", Observed: 1e7, Limit: 5e7, Comparison: "lte", Passed: true}}
	v := build(ev, Options{})
	if v.Banner != "FAIL" || v.Headline != "Every objective passed, but journeys failed." {
		t.Errorf("verdict %q: %q", v.Banner, v.Headline)
	}
	if len(v.Reasons) != 1 || v.Reasons[0].Text != "415 journeys failed (41.5% of 1,000); most often op_failed at pay (400)." {
		t.Errorf("reasons %+v", v.Reasons)
	}
}

func TestTextSummary(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteTextDir(writeRun(t), &buf, TextOptions{}); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	for _, want := range []string{"⚠ INVALID", "THRESHOLDS", "✓", "✗", "browse / list", "LATENCY", "JOURNEYS", "CHECKS", "status ok", "received 750 kB", "peak in flight 6", "GENERATOR"} {
		if !strings.Contains(out, want) {
			t.Errorf("text summary lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "\x1b[") {
		t.Error("color codes without Color")
	}
	buf.Reset()
	if err := WriteTextDir(writeRun(t), &buf, TextOptions{Color: true}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "\x1b[31m✗\x1b[0m") {
		t.Error("no colored ✗ with Color")
	}
}

func TestTimelineCapsPoints(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	ev := &Evidence{Start: start}
	for i := 0; i < 1000; i++ {
		ev.Intervals = append(ev.Intervals, Interval{Start: start.Add(time.Duration(i) * time.Second), End: start.Add(time.Duration(i+1) * time.Second),
			Counters: map[string]uint64{"ops.total": 10, "in_flight": uint64(i)}, Histograms: map[string]*hdr.Histogram{"a.b.latency_nano": hist(1e6)}})
	}
	tl := newTimeline(ev, 300)
	if tl.len() > 300 || tl.len() < 200 {
		t.Fatalf("%d buckets", tl.len())
	}
	if r := tl.rate("ops.total"); math.Abs(r[0]-10) > 1e-9 {
		t.Errorf("rate %v, want 10/s after merging", r[0])
	}
	if g := tl.gauge("in_flight"); g[0] != 3 {
		t.Errorf("gauge %v, want the last value of the bucket (3)", g[0])
	}
	if h := tl.buckets[0].hists["a.b.latency_nano"]; h == nil || h.TotalCount() != 4 {
		t.Error("histograms not merged")
	}
	if math.Abs(tl.span-1000) > 1e-6 {
		t.Errorf("span %v", tl.span)
	}
}

// The scenario table reports journey duration at p50, p90, p95, p99 and
// max, the percentiles k6 prints for iteration_duration.
func TestScenarioTableDurationPercentiles(t *testing.T) {
	durs := make([]int64, 0, 100)
	for i := 1; i <= 100; i++ {
		durs = append(durs, int64(i)*1_000_000)
	}
	ev := &Evidence{
		Counters:   map[string]uint64{"journeys.shop.completed": 100},
		Histograms: map[string]*hdr.Histogram{journeyHist + "shop": hist(durs...)},
	}
	tl := newTimeline(ev, MaxPoints)
	tab := scenarioTable(ev, tl, scenarioStats(ev, nil))
	if len(tab.Rows) != 1 {
		t.Fatalf("%d rows, want 1", len(tab.Rows))
	}
	cells := tab.Rows[0].Cells
	if len(cells) != len(tab.Cols) {
		t.Fatalf("%d cells for %d columns", len(cells), len(tab.Cols))
	}
	want := map[string]string{"Duration p50": "50 ms", "p90": "90 ms", "p95": "95 ms", "p99": "99 ms", "Max": "100 ms"}
	for i, c := range tab.Cols {
		if w, ok := want[c.Label]; ok {
			if cells[i].Text != w {
				t.Errorf("%s = %q, want %q", c.Label, cells[i].Text, w)
			}
			delete(want, c.Label)
		}
	}
	if len(want) > 0 {
		t.Errorf("scenario table lacks columns %v", want)
	}
}
