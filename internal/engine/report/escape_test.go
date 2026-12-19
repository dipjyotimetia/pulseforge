package report

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
)

// hostileEvidence names every user-controlled thing (plan, run, scenario,
// step, error class, status, check, failure reason, worker) with markup.
func hostileEvidence(t *testing.T, payloads map[string]string) *Evidence {
	t.Helper()
	scen, stepName := payloads["scenario"], payloads["step"]
	key := scen + "." + stepName + ".latency_nano"
	start := time.Unix(1_700_000_000, 0)
	counters := func(i uint64) map[string]uint64 {
		return map[string]uint64{
			"ops.total": 10, "ops.failed": 1 + i, key + ".total": 10, key + ".errors": 1 + i,
			"ops.failed." + payloads["class"]: 1 + i, "ops.status." + payloads["status"]: 1 + i,
			"journeys." + scen + ".completed": 9, "journeys." + scen + ".failed": 1,
			"journey.failed." + payloads["reason"] + "@" + stepName: 1,
			"checks." + payloads["check"] + ".total":                10, "checks." + payloads["check"] + ".pass": 9,
			"checks.total": 10, "checks.pass": 9,
			"worker:" + payloads["worker"] + ":ops.total": 10,
			"active." + scen: 2, "active.other": 1, "in_flight": 3,
			"bytes.sent": 100, "bytes.received": 900, "bytes." + scen + ".sent": 100, "bytes." + scen + ".received": 900,
		}
	}
	// Request phases and per-scenario bytes carry the names too.
	hists := map[string]*hdr.Histogram{key: hist(1e6, 2e6, 5e6), journeyHist + scen: hist(3e6, 9e6),
		"phase_nano:waiting": hist(1e6, 4e6), "phase_nano:waiting:" + scen + "." + stepName: hist(1e6, 4e6),
		"phase_nano:connect": hist(3e6, 3e6), "phase_nano:connect:" + scen + "." + stepName: hist(3e6, 3e6)}
	ev := &Evidence{
		Fleet:      true,
		RunID:      payloads["run"],
		Start:      start,
		End:        start.Add(3 * time.Second),
		Counters:   counters(0),
		Histograms: hists,
		Plan:       &planv0.Plan{Header: &planv0.Header{Name: payloads["plan"]}, Metrics: []*planv0.MetricDef{{Scenario: scen, Step: stepName, Measure: "latency_nano"}}},
		Workers:    []Worker{{ID: payloads["worker"], Uploaded: true, HasStats: true, Requests: 10, Errors: 1, P99: time.Millisecond}},
	}
	ev.Report.ExitCode = 1
	ev.Report.Objectives = []evidencev0.ObjectiveRecord{{MetricKey: key, Statistic: "p95", Observed: 5e6, Limit: 1e6, Comparison: "lte"}}
	for i := range 3 {
		ev.Intervals = append(ev.Intervals, Interval{
			Start: start.Add(time.Duration(i) * time.Second), End: start.Add(time.Duration(i+1) * time.Second),
			Counters:   counters(uint64(i)),
			Histograms: map[string]*hdr.PackedHistogram{key: packedHist(1e6, 2e6, int64(i+1)*5e6)},
		})
	}
	return ev
}

// Every user-controlled string reaches the page escaped: as text, in
// attributes, in the SVG and in the chart data the script reads.
func TestHTMLEscapesUserStrings(t *testing.T) {
	payloads := map[string]string{
		"scenario": `<script>alert(1)</script>`,
		"step":     `<img src=x onerror=alert(2)>`,
		"class":    `"><svg onload=alert(3)>`,
		"status":   `<b>503</b>`,
		"check":    `<i onclick=alert(4)>ok</i>`,
		"reason":   `<iframe src=javascript:alert(5)>`,
		"worker":   `<u>w'1</u>`,
		"plan":     `</title><script>alert(6)</script>`,
		"run":      `run"><script>alert(7)</script>`,
	}
	var buf bytes.Buffer
	if err := Render(hostileEvidence(t, payloads), &buf, Options{Now: time.Unix(1_700_000_100, 0)}); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	for what, p := range payloads {
		t.Run(what, func(t *testing.T) {
			if n := strings.Count(out, p); n > 0 {
				i := strings.Index(out, p)
				t.Errorf("raw %s %q appears %d times, first at …%s…", what, p, n, out[max(0, i-80):min(len(out), i+len(p)+20)])
			}
		})
	}
	// The scenario name is shown (escaped) in the scenario table, the step
	// table, the step charts and the chart data.
	if c := strings.Count(out, "&lt;script&gt;alert(1)&lt;/script&gt;"); c < 3 {
		t.Errorf("escaped scenario name appears %d times; is it rendered at all?", c)
	}
	inJSON, err := json.Marshal(payloads["scenario"])
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, string(inJSON[1:len(inJSON)-1])) {
		t.Error("scenario name missing from the chart data, or not \\u-escaped there")
	}
	// The timing breakdown names the step (in the bar chart, its
	// tooltips and the per-step table) with the scenario escaped too.
	i, j := strings.Index(out, `<h2 id="timing">`), strings.Index(out, `<h2 id="tables">`)
	if i < 0 || j < i {
		t.Fatal("no timing breakdown")
	}
	if c := strings.Count(out[i:j], "&lt;script&gt;alert(1)&lt;/script&gt; / &lt;img"); c < 3 {
		t.Errorf("escaped step label appears %d times in the timing breakdown", c)
	}
	// The page's own script elements are the only ones.
	if got, want := strings.Count(out, "<script"), 2; got != want {
		t.Errorf("%d <script elements, want %d (the data and the page script)", got, want)
	}
}

func TestJSONDataEscapesMarkup(t *testing.T) {
	got := string(jsonData(map[string]string{"n": `</script><!-- & ` + "\u2028"}))
	for _, bad := range []string{"<", ">", "&", "\u2028"} {
		if strings.Contains(got, bad) {
			t.Errorf("chart data %s contains raw %q", got, bad)
		}
	}
}
