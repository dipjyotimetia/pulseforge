package report

import (
	"html/template"
	"math"
	"strconv"
	"strings"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	"github.com/dipjyotimetia/typhon/internal/engine/report/humanize"
	"github.com/dipjyotimetia/typhon/internal/engine/report/reasons"
	"github.com/dipjyotimetia/typhon/internal/engine/slo"
)

// DefaultApdexT is the APDEX satisfied threshold when Options sets none.
const DefaultApdexT = 500 * time.Millisecond

// Options tunes a report.
type Options struct {
	// ApdexT is the APDEX "satisfied" threshold T; tolerating is up to 4T.
	// Zero selects DefaultApdexT.
	ApdexT time.Duration
	// Title replaces the page title.
	Title string
	// Now stamps the report; zero uses the current time.
	Now time.Time
	// Version is the typhon version rendering the report, shown when
	// the evidence does not record the one that ran.
	Version string
}

// view is everything the HTML template prints, already formatted.
type view struct {
	Title, RunID, PlanName       string
	Status, Banner, Headline     string
	ExitCode                     int
	Reasons                      []reasonView
	Meta                         []metaItem
	Fleet                        bool
	KPIs                         []kpi
	TileCols                     int
	Objectives, Validity         []checkRow
	SLOs                         []sloView
	IntervalNote                 string
	Charts                       []chartCard
	Stack                        []chartCard
	StackNote                    string
	StepCharts                   []chartCard
	StepLegend                   []legendItem
	Dist                         []distPanel
	Timing                       *timingView
	Scenarios, Steps             table
	ErrorClasses, StatusCodes    []barRow
	ErrorsByStep                 []barRow
	Failures                     []barRow
	Checks                       []barRow
	ChecksSummary                string
	Correct                      correctness
	Workers                      table
	Balance                      []segment
	WorkerChart                  chartCard
	Data                         template.JS
	Generated, ApdexT, Generator string
	Notes                        []string
}

type reasonView struct {
	Severity, Icon, Text string
}

type metaItem struct {
	Label, Value string
	Mono         bool
}

type kpi struct {
	Label, Value, Note, Class string
	Spark                     template.HTML
}

type chartCard struct {
	ID, Title, Desc string
	SVG             template.HTML
}

type legendItem struct{ Name, Class string }

type checkRow struct {
	Name, Detail, Observed, Limit string
	Passed                        bool
}

// barRow is a counted row with an inline share bar.
type barRow struct {
	Name, Detail, Count, Share, Class string
	// Bar is the bar's width, percent of the largest row.
	Bar float64
	// Plain names are prose, not identifiers.
	Plain bool
}

// segment is one part of the load-balance bar.
type segment struct {
	Name, Share, Tip, Class string
	Width                   float64
	Label                   bool
}

// distPanel is one latency distribution: a step, or all requests.
type distPanel struct {
	ID, Name           string
	Spectrum, Histo    template.HTML
	Stats              []metaItem
	Selected, NoSelect bool
}

// table is a generic sortable table.
type table struct {
	ID     string
	Cols   []col
	Rows   []row
	Filter bool
}

type col struct {
	Label, Title string
	Left, NoSort bool
}

type row struct {
	Cells []cell
}

type cell struct {
	Text  string
	HTML  template.HTML
	Sort  string
	Class string
	Left  bool
}

func numCell(text string, v float64, class string) cell {
	s := ""
	if !math.IsNaN(v) {
		s = strconv.FormatFloat(v, 'g', 10, 64)
	}
	return cell{Text: text, Sort: s, Class: class}
}

func countCell(n uint64, class string) cell {
	return numCell(fmtCount(n), float64(n), class)
}

func msCell(h *hdr.Histogram, p float64) cell {
	if h == nil || h.TotalCount() == 0 {
		return cell{Text: "—"}
	}
	var ns float64
	switch {
	case p < 0:
		ns = float64(h.Min())
	case p >= 100:
		ns = float64(h.Max())
	default:
		ns = float64(h.ValueAtPercentile(p))
	}
	return numCell(fmtMs(ns), ns, "")
}

func meanCell(h *hdr.Histogram) cell {
	if h == nil || h.TotalCount() == 0 {
		return cell{Text: "—"}
	}
	return numCell(fmtMs(h.Mean()), h.Mean(), "")
}

func pctl(h *hdr.Histogram, p float64) string {
	if h == nil || h.TotalCount() == 0 {
		return "—"
	}
	return fmtMs(float64(h.ValueAtPercentile(p)))
}

func rateOrDash(n, secs float64) string {
	if secs <= 0 {
		return "—"
	}
	return fmtRate(n / secs)
}

func pctOrDash(n, of uint64) string {
	if of == 0 {
		return "—"
	}
	return fmtPct(float64(n) / float64(of))
}

func errClass(n, of uint64) string {
	if n > 0 && of > 0 {
		return "bad"
	}
	return ""
}

// verdictWords names the verdict and gives a one-line headline that says
// why, from the first reasons.
func verdictWords(r reportExit, rs []reasons.Reason) (status, banner, headline string) {
	switch {
	case r.invalid || r.exit == 2:
		status, banner = "invalid", "INVALID"
		headline = "The run cannot be judged: the load generator did not deliver what it promised."
	case r.exit == 3:
		status, banner = "error", "ERROR"
		headline = "The run could not be evaluated (tool or configuration error)."
	case r.fail || r.exit == 1:
		status, banner = "fail", "FAIL"
		var obj, jr int
		for _, x := range rs {
			switch {
			case x.Kind == reasons.KindObjective:
				obj++
			case x.Kind == reasons.KindJourneys && x.Severity == reasons.Fail:
				jr++
			}
		}
		switch {
		case obj > 0 && jr > 0:
			headline = "The run was valid, but " + plural(obj, "objective", "objectives") + " failed and journeys failed."
		case obj > 0:
			headline = "The run was valid, but " + plural(obj, "objective", "objectives") + " failed."
		case jr > 0:
			headline = "Every objective passed, but journeys failed."
		default:
			headline = "The run failed."
		}
	default:
		status, banner = "pass", "PASS"
		headline = "The run was valid and every objective passed."
	}
	return status, banner, headline
}

type reportExit struct {
	exit          int
	invalid, fail bool
}

func plural(n int, one, many string) string {
	if n == 1 {
		return "1 " + one
	}
	return strconv.Itoa(n) + " " + many
}

func reasonViews(rs []reasons.Reason) []reasonView {
	out := make([]reasonView, 0, len(rs))
	for _, r := range rs {
		icon := "✗"
		switch r.Severity {
		case reasons.Invalid:
			icon = "⚠"
		case reasons.Warn:
			icon = "!"
		}
		out = append(out, reasonView{Severity: string(r.Severity), Icon: icon, Text: r.Message})
	}
	return out
}

func build(ev *Evidence, opts Options) view {
	if opts.ApdexT <= 0 {
		opts.ApdexT = DefaultApdexT
	}
	now := opts.Now
	if now.IsZero() {
		now = time.Now()
	}
	v := view{
		Title:     opts.Title,
		RunID:     ev.RunID,
		ExitCode:  ev.Report.ExitCode,
		Fleet:     ev.Fleet,
		Generated: now.UTC().Format("2006-01-02 15:04 UTC"),
		ApdexT:    fmtMs(float64(opts.ApdexT)),
		Generator: "Typhon",
	}
	if opts.Version != "" {
		v.Generator += " " + opts.Version
	}
	if v.RunID == "" {
		v.RunID = "unnamed run"
	}
	if ev.Plan != nil {
		v.PlanName = ev.Plan.GetHeader().GetName()
	}
	if v.Title == "" {
		v.Title = "Typhon report — " + v.RunID
		if v.PlanName != "" {
			v.Title = "Typhon report — " + v.PlanName + " — " + v.RunID
		}
	}
	rs := reasons.Compute(reasonInput(ev))
	v.Status, v.Banner, v.Headline = verdictWords(reportExit{ev.Report.ExitCode, ev.Report.Invalid, ev.Report.ObjectiveFail}, rs)
	v.Reasons = reasonViews(rs)

	steps := stepStats(ev, stepKeys(ev))
	scen := scenarioStats(ev, steps)
	tl := newTimeline(ev, MaxPoints)
	cs := newChartSet(tl)
	all := mergeSteps(ev.Histograms, seriesOf(steps))

	v.Meta = metaItems(ev, scen, opts)
	v.KPIs = kpis(ev, tl, all, steps, opts.ApdexT)
	v.TileCols = tileColumns(len(v.KPIs))
	v.Objectives = objectiveRows(ev)
	v.Validity = validityRows(ev)
	v.SLOs = sloViews(ev)
	if tl.len() > 0 {
		v.IntervalNote = "Each point is " + fmtDur(tl.step) + " of the run. Hover a chart to read every series at that moment; the crosshair follows on every chart."
	}
	limits := objectiveLimits(ev)
	v.Charts = timeCharts(ev, tl, cs, steps, all, limits)
	v.Stack, v.StackNote = loadStack(ev, tl, cs, steps)
	v.StepCharts, v.StepLegend = stepCharts(tl, cs, steps, limits)
	v.Dist = distPanels(all, steps, limits)
	v.Timing = timingSection(phaseBreakdown(ev, steps))
	v.Scenarios = scenarioTable(ev, tl, scen)
	v.Steps = stepTable(ev, tl, steps, opts.ApdexT)
	errorSections(&v, ev, steps)
	v.Correct = correctnessView(ev, tl, cs)
	if ev.Fleet {
		v.Workers, v.Balance = workerTable(ev)
		v.WorkerChart = workerChart(ev, tl, cs)
	}
	if len(steps) == 0 {
		v.Notes = append(v.Notes, "This evidence has no per-step latency series. Engines from this version measure every op step; older runs only measured steps listed under metrics.")
	}
	v.Data = jsonData(cs.json())
	return v
}

func seriesOf(steps []stepStat) []stepSeries {
	out := make([]stepSeries, len(steps))
	for i, s := range steps {
		out[i] = s.stepSeries
	}
	return out
}

func metaItems(ev *Evidence, scen []scenarioStat, opts Options) []metaItem {
	var m []metaItem
	add := func(label, value string, mono bool) {
		if value != "" {
			m = append(m, metaItem{label, value, mono})
		}
	}
	if ev.Plan != nil {
		add("Plan", ev.Plan.GetHeader().GetName(), false)
	}
	names := make([]string, len(scen))
	for i, s := range scen {
		names[i] = s.Name
	}
	if len(names) > 0 {
		add("Scenarios", strings.Join(names, ", "), false)
	}
	if !ev.Start.IsZero() {
		add("Started", ev.Start.UTC().Format("2006-01-02 15:04:05 UTC"), false)
	}
	if !ev.End.IsZero() {
		add("Ended", ev.End.UTC().Format("15:04:05 UTC"), false)
	}
	add("Duration", fmtDur(ev.RateWindow()), false)
	if ev.Drain > 0 {
		add("Drain", fmtDur(ev.Drain)+" after the hard end (journeys in flight finishing; not in rates)", false)
	}
	if ev.Fleet {
		add("Workers", strconv.Itoa(len(ev.Workers))+" (distributed)", false)
	} else {
		add("Workers", "1 (single process)", false)
	}
	ver := ev.Version
	if ver == "" {
		ver = opts.Version
	}
	add("Version", ver, true)
	add("Exit code", strconv.Itoa(ev.Report.ExitCode), true)
	add("Run ID", ev.RunID, true)
	return m
}

func kpis(ev *Evidence, tl *timeline, all *hdr.Histogram, steps []stepStat, apdexT time.Duration) []kpi {
	c := ev.Counters
	total, failed := c["ops.total"], c["ops.failed"]
	okAll := okSteps(ev.Histograms, seriesOf(steps))
	secs := ev.RateWindow().Seconds()
	rps := tl.rate("ops.total")
	var out []kpi
	out = append(out, kpi{Label: "Requests", Value: fmtCount(total), Note: fmtCount(failed) + " failed", Spark: sparkline(rps, "requests per second")})
	thr := kpi{Label: "Throughput", Value: rateOrDash(float64(total), secs), Note: "mean", Spark: sparkline(rps, "requests per second")}
	if p := peak(rps); !math.IsNaN(p) {
		thr.Note = "mean · peak " + fmtRate(p)
	}
	out = append(out, thr)
	errPct := make([]float64, tl.len())
	for i, b := range tl.buckets {
		errPct[i] = math.NaN()
		if n := b.counters["ops.total"]; n > 0 {
			errPct[i] = float64(b.counters["ops.failed"]) / float64(n)
		}
	}
	out = append(out, kpi{Label: "Error rate", Value: pctOrDash(failed, total), Note: fmtCount(failed) + " of " + fmtCount(total), Class: errClass(failed, total), Spark: sparkline(errPct, "error rate")})
	overall := func(b bucket) *hdr.Histogram { return mergeSteps(b.hists, seriesOf(steps)) }
	for _, p := range []float64{50, 95, 99} {
		name := "p" + strconv.FormatFloat(p, 'f', -1, 64)
		out = append(out, kpi{Label: name + " latency", Value: pctl(all, p), Note: "all requests", Spark: sparkline(tl.pct(overall, p), name+" latency")})
	}
	if j := journeyTotals(ev); j.Started > 0 {
		k := kpi{Label: "Journeys done", Value: fmtCount(j.Completed), Note: fmtCount(j.Failed) + " failed"}
		if j.Interrupted > 0 {
			k.Note += " · " + fmtCount(j.Interrupted) + " cut off"
		}
		jr := tl.sumRate(func(k string) bool {
			return strings.HasPrefix(k, "journeys.") && (strings.HasSuffix(k, ".completed") || strings.HasSuffix(k, ".failed"))
		})
		if peak(jr) == 0 || math.IsNaN(peak(jr)) {
			jr = tl.rate("completed")
		}
		k.Spark = sparkline(jr, "journeys per second")
		out = append(out, k)
	}
	if in, sent := c["bytes.received"], c["bytes.sent"]; in+sent > 0 {
		out = append(out, kpi{Label: "Data received", Value: fmtBytes(float64(in)), Note: "sent " + fmtBytes(float64(sent)),
			Spark: sparkline(tl.rate("bytes.received"), "bytes received per second")})
	}
	if tl.hasGauge("in_flight") || tl.hasGauge("vus") {
		inf, vus := tl.peakGauge("in_flight"), tl.peakGauge("vus")
		k := kpi{Label: "Peak in flight", Value: fmtNum(peak(inf)), Spark: sparkline(inf, "journeys in flight")}
		if p := peak(vus); !math.IsNaN(p) && p > 0 {
			k.Note = "peak VUs " + fmtNum(p)
		} else {
			k.Note = "journeys at once"
		}
		if math.IsNaN(peak(inf)) {
			k = kpi{Label: "Peak VUs", Value: fmtNum(peak(vus)), Spark: sparkline(vus, "virtual users")}
		}
		out = append(out, k)
	}
	if all, _ := checkStats(c); all.Total > 0 {
		out = append(out, kpi{Label: "Checks passed", Value: pctOrDash(all.Pass, all.Total), Note: fmtCount(all.Pass) + " of " + fmtCount(all.Total), Class: errClass(all.failed(), all.Total)})
	}
	if all != nil {
		score := apdex(all, okAll, apdexT, failed, total)
		word, cl := apdexWord(score)
		out = append(out, kpi{Label: "APDEX", Value: strconv.FormatFloat(score, 'f', 2, 64), Note: word + " · T = " + fmtMs(float64(apdexT)), Class: "apdex-" + cl})
	}
	return out
}

func objectiveRows(ev *Evidence) []checkRow {
	var out []checkRow
	for i := range ev.Report.Objectives {
		o := &ev.Report.Objectives[i]
		if slo.IsStatistic(o.GetStatistic()) {
			// SLOs have a section of their own.
			continue
		}
		u := statisticUnitOf(o.GetStatistic())
		name := humanSeries(o.GetMetricKey())
		if name == "" {
			name = "threshold " + strconv.Itoa(int(o.GetThresholdId()))
		}
		obs := fmtUnit(u, o.GetObserved())
		if !o.GetPassed() && o.GetObserved() == 0 && o.GetMetricKey() != "" && u == humanize.UnitNanos {
			obs = "no samples"
		}
		out = append(out, checkRow{
			Name:     name,
			Detail:   statLabel(o.GetStatistic()),
			Observed: obs,
			Limit:    cmpSymbol(o.GetComparison()) + " " + fmtUnit(u, o.GetLimit()),
			Passed:   o.GetPassed(),
		})
	}
	return out
}

func validityRows(ev *Evidence) []checkRow {
	var out []checkRow
	for i := range ev.Report.Validity {
		r := &ev.Report.Validity[i]
		u := signalUnitOf(r.GetSignal())
		obs := fmtUnit(u, r.GetObserved())
		if r.GetSignal() == "clock_skew_uncertainty_ms" && r.GetObserved() < 0 {
			obs = "not measured"
		}
		out = append(out, checkRow{
			Name:     signalLabel(r.GetSignal()),
			Detail:   r.GetSignal(),
			Observed: obs,
			Limit:    cmpSymbol(r.GetComparison()) + " " + fmtUnit(u, r.GetLimit()),
			Passed:   r.GetPassed(),
		})
	}
	return out
}

func signedMs(d time.Duration) string {
	if d > -10*time.Microsecond && d < 10*time.Microsecond {
		return "<0.01 ms"
	}
	if d > 0 {
		return "+" + fmtMs(float64(d))
	}
	return "−" + fmtMs(float64(-d))
}

// tileColumns lays n KPI tiles out in at most two even rows.
func tileColumns(n int) int {
	if n <= 7 {
		return max(n, 1)
	}
	return (n + 1) / 2
}
