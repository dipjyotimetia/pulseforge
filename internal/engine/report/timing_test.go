package report

import (
	"bytes"
	"encoding/json"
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
	"github.com/dipjyotimetia/pulseforge/internal/engine/report/phases"
	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
	"google.golang.org/protobuf/proto"
)

// phaseEvidence is a two-scenario run whose requests spend most of their
// time opening connections (connect, tls), with run-wide and per-step
// phase histograms, an extra protocol phase and per-scenario bytes.
func phaseEvidence() *Evidence {
	const pay, home = "shop.pay.latency_nano", "browse.home.latency_nano"
	n := func(v int64, k int) []int64 {
		out := make([]int64, k)
		for i := range out {
			out[i] = v
		}
		return out
	}
	h := map[string]*hdr.Histogram{
		pay: hist(n(30e6, 10)...), home: hist(n(10e6, 10)...),
		// Every connection is new: connect and tls are never 0.
		"phase_nano:blocked:shop.pay": hist(n(0, 10)...), "phase_nano:blocked:browse.home": hist(n(0, 10)...),
		"phase_nano:dns:shop.pay": hist(n(500, 10)...), "phase_nano:dns:browse.home": hist(n(500, 10)...), // under 1us: 0
		"phase_nano:connect:shop.pay": hist(n(5e6, 10)...), "phase_nano:connect:browse.home": hist(n(3e6, 10)...),
		"phase_nano:tls:shop.pay": hist(n(5e6, 10)...), "phase_nano:tls:browse.home": hist(n(3e6, 10)...),
		"phase_nano:sending:shop.pay": hist(n(1e6, 10)...), "phase_nano:sending:browse.home": hist(n(1e6, 10)...),
		"phase_nano:waiting:shop.pay": hist(n(18e6, 10)...), "phase_nano:waiting:browse.home": hist(n(2e6, 10)...),
		"phase_nano:receiving:shop.pay": hist(n(1e6, 10)...), "phase_nano:receiving:browse.home": hist(n(1e6, 10)...),
		"phase_nano:zz_custom:shop.pay": hist(n(2e6, 10)...),
	}
	// Run-wide keys merge the steps, as the engine records them.
	for _, ph := range []string{"blocked", "dns", "connect", "tls", "sending", "waiting", "receiving", "zz_custom"} {
		run := iev.NewLatencyHistogram()
		for _, st := range []string{"shop.pay", "browse.home"} {
			if sh := h["phase_nano:"+ph+":"+st]; sh != nil {
				run.Merge(sh)
			}
		}
		h["phase_nano:"+ph] = run
	}
	start := time.Unix(1_700_000_000, 0)
	return &Evidence{
		RunID: "phases", Start: start, End: start.Add(10 * time.Second),
		Plan: &planv0.Plan{Metrics: []*planv0.MetricDef{{Scenario: "shop", Step: "pay", Measure: "latency_nano"}, {Scenario: "browse", Step: "home", Measure: "latency_nano"}}},
		Counters: map[string]uint64{"ops.total": 20, pay + ".total": 10, home + ".total": 10,
			"bytes.sent": 3_000, "bytes.received": 120_000,
			"bytes.shop.sent": 2_000, "bytes.shop.received": 100_000, "bytes.browse.sent": 1_000, "bytes.browse.received": 20_000},
		Histograms: h,
	}
}

func renderEv(t *testing.T, ev *Evidence) string {
	t.Helper()
	var buf bytes.Buffer
	if err := Render(ev, &buf, Options{Now: time.Unix(1_700_000_100, 0)}); err != nil {
		t.Fatal(err)
	}
	return buf.String()
}

// section is the page between the timing heading and the next one.
func timingHTML(t *testing.T, out string) string {
	t.Helper()
	i, j := strings.Index(out, `<h2 id="timing">`), strings.Index(out, `<h2 id="tables">`)
	if i < 0 || j < i {
		t.Fatal("no Request timing breakdown section")
	}
	return out[i:j]
}

func TestTimingSection(t *testing.T) {
	out := renderEv(t, phaseEvidence())
	if !strings.Contains(out, `<a href="#timing">Timing</a>`) {
		t.Error("no nav link to the timing section")
	}
	sec := timingHTML(t, out)
	for _, want := range []string{
		`Request timing breakdown`,
		`<svg class="chart phases" id="phase-bars"`, // the stacked bars, drawn server-side
		`<table id="phases-run"`,                    // run-wide table
		`<table id="phases-step-0"`, `<table id="phases-step-1"`,
		`<details class="phase-step"><summary><span class="sub">shop /</span> <b class="mono">pay</b>`,
		`largest waiting (56.2%)`,                            // shop/pay's dominant phase
		`New connections (dns &#43; connect &#43; tls) take`, // the reuse hint (html/template escapes +)
		`At least half the requests opened one`,
		`class="key sq s2"></span> <span class="mono">connect</span>`,   // fixed phase colours
		`class="key sq s0"></span> <span class="mono">zz_custom</span>`, // first extra: grey
		`zz_custom`, // extra phase
	} {
		if !strings.Contains(sec, want) {
			t.Errorf("timing section lacks %q", want)
		}
	}
	if strings.Contains(sec, "blocked) for") {
		t.Error("blocked hint without any blocked time")
	}
	// Canonical order, extras last, in the legend and the run table.
	order := regexp.MustCompile(`<span class="mono">([a-z_]+)</span></td>`).FindAllStringSubmatch(sec[strings.Index(sec, `id="phases-run"`):], 8)
	var got []string
	for _, m := range order {
		got = append(got, m[1])
	}
	if want := "blocked,dns,connect,tls,sending,waiting,receiving,zz_custom"; strings.Join(got, ",") != want {
		t.Errorf("run table order %v, want %s", got, want)
	}
	legend := regexp.MustCompile(`<li><span class="key sq s\d"></span>([a-z_]+)</li>`).FindAllStringSubmatch(sec, -1)
	if len(legend) != 8 || legend[0][1] != "blocked" || legend[7][1] != "zz_custom" {
		t.Errorf("legend %v", legend)
	}
	// dns (500ns) is below the 1us floor: 0, not "<0.01 ms".
	dns := regexp.MustCompile(`(?s)<span class="mono">dns</span></td>(.*?)</tr>`).FindStringSubmatch(sec)
	if dns == nil || strings.Contains(dns[1], "&lt;0.01") || strings.Count(dns[1], ">0 ms<") != 6 {
		t.Errorf("dns row should be all 0 ms: %v", dns)
	}
	// Bars: all requests, then each step; tooltips carry the values.
	bars := sec[strings.Index(sec, `id="phase-bars"`):]
	for _, want := range []string{">All requests<", ">shop / pay<", ">browse / home<", `data-tip="shop / pay&#10;waiting: 18 ms mean (56.2%)`, ">32 ms<"} {
		if !strings.Contains(strings.ReplaceAll(bars, "\n", "&#10;"), want) {
			t.Errorf("phase bars lack %q", want)
		}
	}
	// Bytes per scenario in the scenario table.
	scen := out[strings.Index(out, `<table id="scenarios"`):]
	scen = scen[:strings.Index(scen, "</table>")]
	for _, want := range []string{">Data<", ">100 kB <span class=\"sub\">in</span><br>2 kB <", ">20 kB <span class=\"sub\">in</span><br>1 kB <"} {
		if !strings.Contains(scen, want) {
			t.Errorf("scenario table lacks %q", want)
		}
	}
	if regexp.MustCompile(`\d[eE][+-]?\d`).MatchString(stripTags(sec)) {
		t.Error("timing section has scientific notation")
	}
}

// Evidence without phase keys (older engines, protocols without phases)
// has no timing section, no nav link and no bytes columns.
func TestTimingHiddenWithoutPhases(t *testing.T) {
	out := render(t, writeRun(t))
	for _, bad := range []string{`id="timing"`, `href="#timing"`, `id="phase-bars"`, `>Data in / out<`} {
		if strings.Contains(out, bad) {
			t.Errorf("report without phase keys has %q", bad)
		}
	}
	if timingSection(phases.Breakdown{}) != nil {
		t.Error("empty breakdown builds a section")
	}
}

func TestPhaseHints(t *testing.T) {
	st := func(name string, avg float64, p95 int64) phases.Stat {
		return phases.Stat{Phase: name, Count: 1, Avg: avg, P95: p95}
	}
	tests := []struct {
		name string
		b    phases.Breakdown
		want []string
	}{
		{"reused connections", phases.Breakdown{Run: []phases.Stat{st("connect", 0.1e6, 0), st("waiting", 20e6, 0)}}, nil},
		{"blocked", phases.Breakdown{Run: []phases.Stat{st("blocked", 5e6, 9e6), st("waiting", 15e6, 0)}},
			[]string{"Requests waited for a free connection or stream (blocked) for 25% of the mean request time (avg 5 ms, p95 9 ms). The connection pool"}},
		{"one step only", phases.Breakdown{
			Run: []phases.Stat{st("connect", 1e6, 0), st("waiting", 99e6, 0)},
			Steps: []phases.StepPhases{
				{Scenario: "a", Step: "login", Phases: []phases.Stat{st("connect", 1e6, 0), st("waiting", 1e6, 0)}},
				{Scenario: "a", Step: "search", Phases: []phases.Stat{st("connect", 0, 0), st("waiting", 98e6, 0)}},
			}},
			[]string{"New connections (dns + connect + tls) take a large share of the mean request time at a / login (50%). Connections are probably not"}},
		{"no time at all", phases.Breakdown{Run: []phases.Stat{st("connect", 0, 0)}}, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := phaseHints(tt.b)
			if len(got) != len(tt.want) {
				t.Fatalf("hints %q, want %d", got, len(tt.want))
			}
			for i := range got {
				if !strings.HasPrefix(got[i], tt.want[i]) {
					t.Errorf("hint %q, want prefix %q", got[i], tt.want[i])
				}
			}
		})
	}
}

// The stacked-bar chart keeps the report's chart proportions from one step
// to many, and caps its rows.
func TestPhaseBarsSize(t *testing.T) {
	for _, n := range []int{1, 5, 30} {
		var b phases.Breakdown
		for i := 0; i < n; i++ {
			b.Steps = append(b.Steps, phases.StepPhases{Scenario: "s", Step: "step-" + strconv.Itoa(i), Phases: []phases.Stat{{Phase: "waiting", Count: 1, Avg: float64(i+1) * 1e6}}})
			b.Run = []phases.Stat{{Phase: "waiting", Count: 1, Avg: 1e6}}
		}
		tv := timingSection(b)
		m := viewBoxRE.FindStringSubmatch(string(tv.Chart))
		if m == nil {
			t.Fatalf("%d steps: chart has no sized viewBox: %.200s", n, tv.Chart)
		}
		w, _ := strconv.ParseFloat(m[2], 64)
		h, _ := strconv.ParseFloat(m[3], 64)
		if h < 100 || h > 400 || w/h < 1.5 || w/h > 10 {
			t.Errorf("%d steps: viewBox %vx%v", n, w, h)
		}
		rows := strings.Count(string(tv.Chart), `class="plabel"`)
		want := min(n, maxPhaseBars)
		if n > 1 {
			want++ // all requests
		}
		if rows != want {
			t.Errorf("%d steps: %d bar rows, want %d", n, rows, want)
		}
		if (n > maxPhaseBars) != (tv.ChartNote != "") || len(tv.Steps) != n {
			t.Errorf("%d steps: note %q, %d step tables", n, tv.ChartNote, len(tv.Steps))
		}
	}
}

// A fleet's merged directory holds the phase histograms merged across
// workers. The report keys them by the series key inside each file, not the
// file name, and reads the contract's "<scenario>/<step>" spelling too.
func TestTimingFleetDir(t *testing.T) {
	merged := filepath.Join(t.TempDir(), "run-9", "merged")
	if err := os.MkdirAll(filepath.Join(merged, "histograms"), 0o755); err != nil {
		t.Fatal(err)
	}
	write := func(name string, v any) {
		raw, _ := json.Marshal(v)
		if err := os.WriteFile(filepath.Join(merged, name), raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("counters.json", map[string]uint64{"ops.total": 4, step + ".total": 4, "bytes.sent": 40, "bytes.received": 400, "bytes.browse.sent": 40, "bytes.browse.received": 400})
	write("summary.json", map[string]any{"schema_version": "evidence/v0", "exit_code": 0, "validity": []any{}, "objectives": []any{}})
	write("fleet.json", map[string]any{"workers": []string{"w-1", "w-2"}, "per_worker": map[string]any{"w-1": map[string]any{"uploaded": true}, "w-2": map[string]any{"uploaded": true}}})
	for i, s := range []struct {
		key string
		h   *hdr.Histogram
	}{
		{step, hist(10e6, 12e6, 14e6, 16e6)},
		{"phase_nano:waiting", hist(8e6, 9e6, 10e6, 11e6)},
		{"phase_nano:waiting:browse/list", hist(8e6, 9e6, 10e6, 11e6)},
		{"phase_nano:blocked", hist(4e6, 4e6, 4e6, 4e6)},
		{"phase_nano:blocked:browse/list", hist(4e6, 4e6, 4e6, 4e6)},
	} {
		msg, err := iev.ToProto(s.key, s.h)
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := proto.Marshal(msg)
		if err := os.WriteFile(filepath.Join(merged, "histograms", "h"+strconv.Itoa(i)+".pb"), raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	out := render(t, filepath.Dir(merged))
	sec := timingHTML(t, out)
	for _, want := range []string{`<table id="phases-run"`, `>browse / list<`, `Requests waited for a free connection or stream (blocked)`} {
		if !strings.Contains(sec, want) {
			t.Errorf("fleet timing section lacks %q", want)
		}
	}
	// One step: its bar is the run's; no separate "All requests" row.
	if strings.Contains(sec, ">All requests<") {
		t.Error("single-step chart repeats the run-wide bar")
	}
}

func TestTextSummaryPhasesAndBytes(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteText(phaseEvidence(), &buf, TextOptions{}); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	for _, want := range []string{
		"REQUEST PHASES",
		"avg 0 ms", // dns, floored
		"New connections (dns + connect + tls) take",
		"      shop ...", "received 100 kB", "sent 2 kB",
		"      browse ...", "received 20 kB",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("text summary lacks %q:\n%s", want, out)
		}
	}
	// k6 order of figures, phases in canonical order, values aligned.
	lines := regexp.MustCompile(`(?m)^    ([a-z_]+) \.+ (avg .*)$`).FindAllStringSubmatch(out, -1)
	var names []string
	col := -1
	for _, l := range lines {
		names = append(names, l[1])
		if !regexp.MustCompile(`^avg [^ ]+ ms +min [^ ]+ ms +med [^ ]+ ms +max [^ ]+ ms +p90 [^ ]+ ms +p95 [^ ]+ ms$`).MatchString(l[2]) {
			t.Errorf("phase line %q", l[0])
		}
		if c := strings.Index(l[0], "min "); col >= 0 && c != col {
			t.Errorf("phase columns not aligned:\n%s", out)
		} else {
			col = c
		}
	}
	if strings.Join(names, ",") != "blocked,dns,connect,tls,sending,waiting,receiving,zz_custom" {
		t.Errorf("phase lines %v", names)
	}
	if strings.Index(out, "REQUEST PHASES") < strings.Index(out, "LATENCY") {
		t.Error("phases print before latency")
	}

	// One scenario: no per-scenario data lines; no phases: no section.
	buf.Reset()
	if err := WriteTextDir(writeRun(t), &buf, TextOptions{}); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(buf.String(), "REQUEST PHASES") || regexp.MustCompile(`(?m)^\s+browse \.`).MatchString(buf.String()) {
		t.Errorf("summary without phases or a second scenario:\n%s", buf.String())
	}
}

// The scenario list includes a scenario seen only in its byte counters.
func TestScenarioNamesFromBytes(t *testing.T) {
	ev := &Evidence{Counters: map[string]uint64{"bytes.sent": 5, "bytes.ws.sent": 5, "bytes.ws.received": 9}, Histograms: map[string]*hdr.Histogram{}}
	if n := scenarioNames(ev, nil); len(n) != 1 || n[0] != "ws" {
		t.Errorf("scenarios %v", n)
	}
	if b := scenarioBytes(ev.Counters); len(b) != 1 || b["ws"] != [2]uint64{5, 9} {
		t.Errorf("bytes %v", b)
	}
	_ = evidencev0.Counters{}
}
