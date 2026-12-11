package report

import (
	"html/template"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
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
}

const schedulerLag = "scheduler_lag_nano"

type view struct {
	Title, RunID, PlanName, Status, Banner, Summary string
	ExitCode                                        int
	Scenarios                                       string
	Started, Duration, Generated                    string
	Fleet                                           bool
	WorkerCount                                     int
	KPIs                                            []kpi
	Journeys                                        []kpi
	Charts                                          []chart
	StepCharts                                      []chart
	Steps                                           []stepRow
	StatusCodes, ErrorClasses                       []countRow
	Objectives                                      []checkRow
	Validity                                        []checkRow
	Workers                                         []workerRow
	Load                                            []countRow
	Failures                                        []countRow
	Checks                                          []checkStat
	ApdexT                                          string
	Notes                                           []string
	IntervalNote                                    string
}

type kpi struct {
	Label, Value, Note, Class string
}

type chart struct {
	ID, Title, Desc string
	SVG             template.HTML
}

type stepRow struct {
	Scenario, Step, Measure                  string
	Count, Rate, Errors, ErrorPct            string
	Min, Mean, P50, P90, P95, P99, P999, Max string
	Apdex, ApdexClass, ApdexWord             string
	ErrClass                                 string
}

type countRow struct {
	Name, Detail, Count, Share, Class string
}

type checkStat struct {
	Name, Total, Passed, Failed, Rate, Class string
}

type checkRow struct {
	Name, Detail, Observed, Limit string
	Passed                        bool
}

type workerRow struct {
	ID, State, Requests, Errors, ErrorPct, P99, Offset, RTT string
	Bad                                                     bool
}

// stepSeries is one non-windowed latency series: scenario.step.measure.
type stepSeries struct {
	key, scenario, step, measure string
}

// stepKeys lists the evidence's per-step latency series, in plan order when
// the plan is present.
func stepKeys(ev *Evidence) []stepSeries {
	var out []stepSeries
	seen := map[string]bool{}
	add := func(key, scenario, step, measure string) {
		if seen[key] || !strings.HasSuffix(measure, "_nano") {
			return
		}
		if _, ok := ev.Histograms[key]; !ok {
			if ev.Counters[key+".total"] == 0 {
				return
			}
		}
		seen[key] = true
		out = append(out, stepSeries{key, scenario, step, measure})
	}
	if ev.Plan != nil {
		for _, m := range ev.Plan.GetMetrics() {
			if m == nil {
				continue
			}
			add(m.GetScenario()+"."+m.GetStep()+"."+m.GetMeasure(), m.GetScenario(), m.GetStep(), m.GetMeasure())
		}
	}
	keys := make([]string, 0, len(ev.Histograms))
	for k := range ev.Histograms {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if k == schedulerLag || strings.Contains(k, "@") || seen[k] {
			continue
		}
		first := strings.Index(k, ".")
		last := strings.LastIndex(k, ".")
		if first < 0 || last <= first {
			continue
		}
		add(k, k[:first], k[first+1:last], k[last+1:])
	}
	return out
}

func (s stepSeries) label() string {
	l := s.scenario + " / " + s.step
	if s.measure != "" && s.measure != "latency_nano" {
		l += " (" + strings.TrimSuffix(s.measure, "_nano") + ")"
	}
	return l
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
	}
	if v.RunID == "" {
		v.RunID = "unnamed run"
	}
	if ev.Plan != nil {
		v.PlanName = ev.Plan.GetHeader().GetName()
	}
	if v.Title == "" {
		v.Title = "PulseForge report — " + v.RunID
		if v.PlanName != "" {
			v.Title = "PulseForge report — " + v.PlanName + " — " + v.RunID
		}
	}
	v.Status, v.Banner, v.Summary = verdictWords(ev)
	dur := ev.Duration()
	if !ev.Start.IsZero() {
		v.Started = ev.Start.UTC().Format("2006-01-02 15:04:05 UTC")
	} else {
		v.Started = "—"
	}
	v.Duration = fmtDur(dur)
	steps := stepKeys(ev)
	v.Scenarios = scenarioList(ev, steps)
	if ev.Fleet {
		v.WorkerCount = len(ev.Workers)
	} else {
		v.WorkerCount = 1
	}

	c := ev.Counters
	total, failed := c["ops.total"], c["ops.failed"]
	secs := dur.Seconds()
	all := overallLatency(ev, steps)
	v.KPIs = []kpi{
		{Label: "Requests", Value: fmtCount(total)},
		{Label: "Throughput", Value: rateOrDash(float64(total), secs), Note: "mean over the run"},
		{Label: "Error rate", Value: pctOrDash(failed, total), Note: fmtCount(failed) + " failed", Class: errClass(failed, total)},
		{Label: "p50 latency", Value: pctl(all, 50)},
		{Label: "p95 latency", Value: pctl(all, 95)},
		{Label: "p99 latency", Value: pctl(all, 99)},
	}
	if j := ev.Journeys; j != nil {
		v.Journeys = []kpi{
			{Label: "started", Value: fmtCount(j.GetJourneysStarted())},
			{Label: "completed", Value: fmtCount(j.GetJourneysCompleted())},
			{Label: "failed", Value: fmtCount(j.GetJourneysFailed()), Class: errClass(j.GetJourneysFailed(), 1)},
			{Label: "interrupted", Value: fmtCount(j.GetJourneysInterrupted())},
		}
	}

	for _, s := range steps {
		v.Steps = append(v.Steps, stepRowFor(ev, s, secs, opts.ApdexT))
	}
	v.StatusCodes = breakdown(c, "ops.status.", total, func(name string) string {
		if n, err := strconv.Atoi(name); err == nil && n >= 400 {
			return "bad"
		}
		return ""
	})
	v.ErrorClasses = breakdown(c, "ops.failed.", failed, func(string) string { return "bad" })
	v.Load = loadRows(c)
	v.Failures = failureRows(c)
	v.Checks = checkRows(c)
	v.Objectives = objectiveRows(ev)
	v.Validity = validityRows(ev)
	v.Workers = workerRows(ev)
	v.Charts, v.StepCharts, v.IntervalNote = charts(ev, steps)
	if len(steps) == 0 {
		v.Notes = append(v.Notes, "This run declared no metrics, so there is no per-step latency. Add a metrics entry per step to the scenario to get one.")
	}
	return v
}

func verdictWords(ev *Evidence) (status, banner, summary string) {
	r := ev.Report
	switch {
	case r.Invalid || r.ExitCode == 2:
		return "invalid", "INVALID", "The load generator could not keep its promises, so this run cannot be judged. See Validity."
	case r.ExitCode == 3:
		return "error", "ERROR", "A threshold could not be evaluated (tool or configuration error)."
	case r.ObjectiveFail || r.ExitCode == 1:
		return "objective-failure", "FAIL", "The run was valid, but an objective failed or journeys failed."
	}
	return "pass", "PASS", "The run was valid and every objective passed."
}

func scenarioList(ev *Evidence, steps []stepSeries) string {
	var names []string
	seen := map[string]bool{}
	if ev.Plan != nil {
		for _, m := range ev.Plan.GetMetrics() {
			if n := m.GetScenario(); n != "" && !seen[n] {
				seen[n] = true
				names = append(names, n)
			}
		}
	}
	for _, s := range steps {
		if !seen[s.scenario] {
			seen[s.scenario] = true
			names = append(names, s.scenario)
		}
	}
	if len(names) == 0 {
		return "—"
	}
	return strings.Join(names, ", ")
}

// overallLatency merges the per-step latency histograms (latency_nano
// measures, or every measure when none is latency).
func overallLatency(ev *Evidence, steps []stepSeries) *hdr.Histogram {
	return mergeSteps(ev.Histograms, steps)
}

func mergeSteps(hists map[string]*hdr.Histogram, steps []stepSeries) *hdr.Histogram {
	var out *hdr.Histogram
	use := func(s stepSeries) bool { return s.measure == "latency_nano" }
	any := false
	for _, s := range steps {
		any = any || use(s)
	}
	if !any {
		use = func(stepSeries) bool { return true }
	}
	for _, s := range steps {
		h := hists[s.key]
		if !use(s) || h == nil || h.TotalCount() == 0 {
			continue
		}
		if out == nil {
			out = iev.NewLatencyHistogram()
		}
		out.Merge(h)
	}
	return out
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

func stepRowFor(ev *Evidence, s stepSeries, secs float64, apdexT time.Duration) stepRow {
	h := ev.Histograms[s.key]
	count := ev.Counters[s.key+".total"]
	errs := ev.Counters[s.key+".errors"]
	if count == 0 && h != nil {
		count = uint64(h.TotalCount())
	}
	r := stepRow{
		Scenario: s.scenario, Step: s.step,
		Count:    fmtCount(count),
		Rate:     rateOrDash(float64(count), secs),
		Errors:   fmtCount(errs),
		ErrorPct: pctOrDash(errs, count),
		ErrClass: errClass(errs, count),
	}
	if s.measure != "latency_nano" {
		r.Measure = strings.TrimSuffix(s.measure, "_nano")
	}
	r.Min, r.Mean, r.P50, r.P90, r.P95, r.P99, r.P999, r.Max = "—", "—", "—", "—", "—", "—", "—", "—"
	r.Apdex = "—"
	if h != nil && h.TotalCount() > 0 {
		r.Min = fmtMs(float64(h.Min()))
		r.Mean = fmtMs(h.Mean())
		r.P50 = pctl(h, 50)
		r.P90 = pctl(h, 90)
		r.P95 = pctl(h, 95)
		r.P99 = pctl(h, 99)
		r.P999 = pctl(h, 99.9)
		r.Max = fmtMs(float64(h.Max()))
		score := apdex(h, apdexT, errs, count)
		r.Apdex = strconv.FormatFloat(score, 'f', 2, 64)
		r.ApdexWord, r.ApdexClass = apdexWord(score)
	}
	return r
}

// apdex scores a latency histogram against T: satisfied at or under T,
// tolerating up to 4T, frustrated above. Failed requests count as
// frustrated: satisfied and tolerating are scaled by the success share.
func apdex(h *hdr.Histogram, t time.Duration, errs, total uint64) float64 {
	n := h.TotalCount()
	if n == 0 {
		return 0
	}
	var sat, tol int64
	for _, bar := range h.Distribution() {
		if bar.Count == 0 {
			continue
		}
		switch {
		case bar.To <= int64(t):
			sat += bar.Count
		case bar.To <= 4*int64(t):
			tol += bar.Count
		}
	}
	score := (float64(sat) + float64(tol)/2) / float64(n)
	if total > 0 && errs > 0 {
		score *= 1 - math.Min(1, float64(errs)/float64(total))
	}
	return score
}

func apdexWord(s float64) (string, string) {
	switch {
	case s >= 0.94:
		return "excellent", "good"
	case s >= 0.85:
		return "good", "good"
	case s >= 0.70:
		return "fair", "warn"
	case s >= 0.50:
		return "poor", "bad"
	}
	return "unacceptable", "bad"
}

func breakdown(c map[string]uint64, prefix string, of uint64, class func(string) string) []countRow {
	type kv struct {
		k string
		v uint64
	}
	var rows []kv
	for k, v := range c {
		if name, ok := strings.CutPrefix(k, prefix); ok && name != "" && v > 0 {
			rows = append(rows, kv{name, v})
		}
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].v != rows[j].v {
			return rows[i].v > rows[j].v
		}
		return rows[i].k < rows[j].k
	})
	out := make([]countRow, 0, len(rows))
	for _, r := range rows {
		out = append(out, countRow{Name: r.k, Count: fmtCount(r.v), Share: pctOrDash(r.v, of), Class: class(r.k)})
	}
	return out
}

// loadRows are the generator's own counters: what it scheduled and what it
// could not send.
func loadRows(c map[string]uint64) []countRow {
	var out []countRow
	add := func(key, label string, bad bool) {
		v, ok := c[key]
		if !ok {
			return
		}
		cl := ""
		if bad && v > 0 {
			cl = "bad"
		}
		out = append(out, countRow{Name: label, Count: fmtCount(v), Class: cl})
	}
	add("scheduled", "Arrivals scheduled", false)
	add("dispatched", "Arrivals dispatched", false)
	add("vu_iterations", "Closed-loop iterations", false)
	add("missed", "Arrivals missed", true)
	add("dropped", "Arrivals dropped (queue full)", true)
	add("in_flight_ceiling_hit", "Refused at in-flight ceiling", true)
	add("arrivals.truncated", "Never scheduled (arrival cap)", true)
	add("paused", "Skipped while paused", false)
	add("interrupted", "Journeys cut off at the hard end", false)
	return out
}

func objectiveRows(ev *Evidence) []checkRow {
	var out []checkRow
	for i := range ev.Report.Objectives {
		o := &ev.Report.Objectives[i]
		u := statisticUnit(o.GetStatistic())
		name := humanSeries(o.GetMetricKey())
		if name == "" {
			name = "threshold " + strconv.Itoa(int(o.GetThresholdId()))
		}
		obs := fmtUnit(u, o.GetObserved())
		if !o.GetPassed() && o.GetObserved() == 0 && o.GetMetricKey() != "" && u == unitNanos {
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

// humanSeries renders "browse.list.latency_nano@5s.." as
// "browse / list, from 5s".
func humanSeries(key string) string {
	if key == "" {
		return ""
	}
	base, window, _ := strings.Cut(key, "@")
	s := base
	first := strings.Index(base, ".")
	last := strings.LastIndex(base, ".")
	if first >= 0 && last > first {
		s = base[:first] + " / " + base[first+1:last]
		if m := base[last+1:]; m != "latency_nano" {
			s += " (" + strings.TrimSuffix(m, "_nano") + ")"
		}
	}
	if window != "" {
		from, to, _ := strings.Cut(window, "..")
		switch {
		case from != "" && to != "":
			s += ", " + from + " to " + to
		case from != "":
			s += ", from " + from
		case to != "":
			s += ", until " + to
		}
	}
	return s
}

func validityRows(ev *Evidence) []checkRow {
	var out []checkRow
	for i := range ev.Report.Validity {
		r := &ev.Report.Validity[i]
		u := signalUnit(r.GetSignal())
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

func workerRows(ev *Evidence) []workerRow {
	var out []workerRow
	for _, w := range ev.Workers {
		r := workerRow{ID: w.ID, Requests: "—", Errors: "—", ErrorPct: "—", P99: "—", Offset: "not measured", RTT: "—"}
		switch {
		case w.Evicted:
			r.State, r.Bad = "failed over", true
		case !w.Uploaded:
			r.State, r.Bad = "no evidence", true
		default:
			r.State = "merged"
		}
		if w.HasStats && w.Uploaded {
			r.Requests = fmtCount(w.Requests)
			r.Errors = fmtCount(w.Errors)
			r.ErrorPct = pctOrDash(w.Errors, w.Requests)
			if w.P99 > 0 {
				r.P99 = fmtMs(float64(w.P99))
			}
		}
		if w.ClockMeasured {
			r.Offset = signedMs(w.ClockOffset)
			r.RTT = fmtMs(float64(w.ClockRTT))
		}
		out = append(out, r)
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
	if d < 0 {
		return "−" + fmtMs(float64(-d))
	}
	return "0 ms"
}

// charts builds the over-time charts from the interval series.
func charts(ev *Evidence, steps []stepSeries) (main, perStep []chart, note string) {
	ivs := ev.Intervals
	origin := ev.Start
	if len(ivs) > 0 && (origin.IsZero() || ivs[0].Start.Before(origin)) {
		origin = ivs[0].Start
	}
	var xs []float64
	var secs []float64
	for _, iv := range ivs {
		d := iv.End.Sub(iv.Start).Seconds()
		secs = append(secs, d)
		xs = append(xs, iv.End.Sub(origin).Seconds()-d/2)
	}
	span := 0.0
	if len(ivs) > 0 {
		span = ivs[len(ivs)-1].End.Sub(origin).Seconds()
	}
	if len(ivs) > 0 {
		w := secs[0]
		if len(secs) > 1 {
			w = secs[len(secs)/2]
		}
		note = "Each point is one " + fmtDur(time.Duration(w*float64(time.Second))) + " interval; hover a chart for values."
	}
	rate := func(key string) []point {
		out := make([]point, len(ivs))
		for i, iv := range ivs {
			y := math.NaN()
			if secs[i] > 0 {
				y = float64(iv.Counters[key]) / secs[i]
			}
			out[i] = point{xs[i], y}
		}
		return out
	}
	pct := func(hist func(Interval) *hdr.Histogram, p float64) []point {
		out := make([]point, len(ivs))
		for i, iv := range ivs {
			y := math.NaN()
			if h := hist(iv); h != nil && h.TotalCount() > 0 {
				y = float64(h.ValueAtPercentile(p)) / 1e6
			}
			out[i] = point{xs[i], y}
		}
		return out
	}

	main = append(main, chart{
		ID: "throughput", Title: "Throughput",
		Desc: "Requests per second, and failed requests per second.",
		SVG: lineChart("throughput-svg", "Throughput over time", yRate, xs, span, []lineSeries{
			{Name: "requests/s", Slot: 1, Points: rate("ops.total")},
			{Name: "errors/s", Slot: 2, Points: rate("ops.failed")},
		}),
	})
	overall := func(iv Interval) *hdr.Histogram { return mergeSteps(iv.Histograms, steps) }
	if len(steps) > 0 {
		main = append(main, chart{
			ID: "latency", Title: "Latency, all steps",
			Desc: "p50, p95 and p99 of every request in each interval.",
			SVG: lineChart("latency-svg", "Latency percentiles over time", yMs, xs, span, []lineSeries{
				{Name: "p50", Slot: 1, Points: pct(overall, 50)},
				{Name: "p95", Slot: 2, Points: pct(overall, 95)},
				{Name: "p99", Slot: 3, Points: pct(overall, 99)},
			}),
		})
	}
	// Status codes over time. Success codes dwarf the rest on a shared
	// axis, so when there are failures the chart shows the codes of 400
	// and above (the throughput chart already has the total).
	codes := topKeys(ev.Counters, "ops.status.", 8)
	var bad []string
	for _, code := range topKeys(ev.Counters, "ops.status.", 1<<10) {
		if n, err := strconv.Atoi(code); err == nil && n >= 400 && len(bad) < 8 {
			bad = append(bad, code)
		}
	}
	title, desc := "Status codes", "Responses per second by protocol status code."
	if len(bad) > 0 {
		codes = bad
		title, desc = "Error status codes", "Responses per second with a status of 400 or above, by code."
	}
	if len(codes) > 0 {
		var ss []lineSeries
		for i, code := range codes {
			ss = append(ss, lineSeries{Name: code, Slot: i + 1, Points: rate("ops.status." + code)})
		}
		main = append(main, chart{
			ID: "status", Title: title, Desc: desc,
			SVG: lineChart("status-svg", title+" over time", yRate, xs, span, ss),
		})
	}
	classes := topKeys(ev.Counters, "ops.failed.", 8)
	if len(classes) > 0 {
		var ss []lineSeries
		for i, cl := range classes {
			ss = append(ss, lineSeries{Name: cl, Slot: i + 1, Points: rate("ops.failed." + cl)})
		}
		main = append(main, chart{
			ID: "errors", Title: "Errors by class",
			Desc: "Failed requests per second by error class.",
			SVG:  lineChart("errors-svg", "Errors by class over time", yRate, xs, span, ss),
		})
	}
	if ev.Counters["vu_iterations"] > 0 {
		main = append(main, chart{
			ID: "iterations", Title: "Closed-loop iterations",
			Desc: "Journeys started per second by closed-loop virtual users.",
			SVG: lineChart("iterations-svg", "Closed-loop iterations over time", yRate, xs, span, []lineSeries{
				{Name: "iterations/s", Slot: 1, Points: rate("vu_iterations")},
			}),
		})
	}
	if ev.Histograms[schedulerLag] != nil {
		lag := func(iv Interval) *hdr.Histogram { return iv.Histograms[schedulerLag] }
		main = append(main, chart{
			ID: "lag", Title: "Scheduler lag",
			Desc: "How late arrivals left the scheduler, p99 per interval. High lag means the generator, not the target, was the bottleneck.",
			SVG: lineChart("lag-svg", "Scheduler lag p99 over time", yMs, xs, span, []lineSeries{
				{Name: "lag p99", Slot: 1, Points: pct(lag, 99)},
			}),
		})
	}
	if ev.Counters["missed"] > 0 {
		main = append(main, chart{
			ID: "missed", Title: "Missed arrivals",
			Desc: "Arrivals the generator could not send on time, per second.",
			SVG: lineChart("missed-svg", "Missed arrivals over time", yRate, xs, span, []lineSeries{
				{Name: "missed/s", Slot: 1, Points: rate("missed")},
				{Name: "dropped/s", Slot: 2, Points: rate("dropped")},
			}),
		})
	}
	for i, s := range steps {
		key := s.key
		h := func(iv Interval) *hdr.Histogram { return iv.Histograms[key] }
		perStep = append(perStep, chart{
			ID: "step-" + strconv.Itoa(i), Title: s.label(),
			SVG: drawLines(sizeCompact, "step-"+strconv.Itoa(i)+"-svg", s.label()+" latency over time", yMs, xs, span, []lineSeries{
				{Name: "p50", Slot: 1, Points: pct(h, 50)},
				{Name: "p95", Slot: 2, Points: pct(h, 95)},
				{Name: "p99", Slot: 3, Points: pct(h, 99)},
			}),
		})
	}
	return main, perStep, note
}

// topKeys lists the suffixes of counters under prefix, largest first.
func topKeys(c map[string]uint64, prefix string, n int) []string {
	rows := breakdown(c, prefix, 0, func(string) string { return "" })
	var out []string
	for _, r := range rows {
		if len(out) == n {
			break
		}
		out = append(out, r.Name)
	}
	return out
}

// failureRows are journey failures by reason, and by reason at a step
// (journey.failed.<reason>[@<step>]).
func failureRows(c map[string]uint64) []countRow {
	var out []countRow
	var total uint64
	for k, v := range c {
		if r, ok := strings.CutPrefix(k, "journey.failed."); ok && !strings.Contains(r, "@") {
			total += v
		}
	}
	for _, r := range breakdown(c, "journey.failed.", total, func(string) string { return "" }) {
		reason, step, _ := strings.Cut(r.Name, "@")
		r.Name, r.Detail = reason, step
		out = append(out, r)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Name != out[j].Name {
			return false
		}
		return out[i].Detail == "" && out[j].Detail != ""
	})
	return out
}

// checkRows are soft checks: checks.<name>.total and .pass.
func checkRows(c map[string]uint64) []checkStat {
	var names []string
	for k := range c {
		if n, ok := strings.CutPrefix(k, "checks."); ok {
			if n, ok := strings.CutSuffix(n, ".total"); ok && n != "" {
				names = append(names, n)
			}
		}
	}
	sort.Strings(names)
	var out []checkStat
	for _, n := range names {
		tot, pass := c["checks."+n+".total"], c["checks."+n+".pass"]
		fail := tot - min(pass, tot)
		cl := ""
		if fail > 0 {
			cl = "bad"
		}
		out = append(out, checkStat{Name: n, Total: fmtCount(tot), Passed: fmtCount(pass), Failed: fmtCount(fail), Rate: pctOrDash(pass, tot), Class: cl})
	}
	return out
}
