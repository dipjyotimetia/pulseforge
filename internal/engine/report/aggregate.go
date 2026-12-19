package report

import (
	"github.com/dipjyotimetia/typhon/internal/engine/record"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	"github.com/dipjyotimetia/typhon/internal/engine/report/humanize"
	"github.com/dipjyotimetia/typhon/internal/engine/report/reasons"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
)

// Aggregates are typed numbers computed from Evidence; the HTML view and
// the terminal summary both format them.

const (
	schedulerLag = "scheduler_lag_nano"
	queueWait    = "queue_wait_nano"
	journeyHist  = "journey_nano:"
)

// stepSeries is one non-windowed latency series: scenario.step.measure.
type stepSeries struct {
	key, scenario, step, measure string
}

func (s stepSeries) label() string {
	l := s.scenario + " / " + s.step
	if s.measure != "" && s.measure != "latency_nano" {
		l += " (" + strings.TrimSuffix(s.measure, "_nano") + ")"
	}
	return l
}

// isStepKey reports whether a histogram key is a per-step series: not a
// generator series, a journey series, or a windowed (@) view.
func isStepKey(k string) bool {
	return k != schedulerLag && k != queueWait && !strings.ContainsAny(k, ":@")
}

// stepKeys lists the evidence's per-step latency series, in plan order when
// the plan is present, then by name.
func stepKeys(ev *Evidence) []stepSeries {
	var out []stepSeries
	seen := map[string]bool{}
	add := func(key, scenario, step, measure string) {
		if seen[key] || !strings.HasSuffix(measure, "_nano") || !isStepKey(key) {
			return
		}
		if _, ok := ev.Histograms[key]; !ok && ev.Counters[key+".total"] == 0 {
			return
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
		if strings.HasPrefix(k, record.OKPrefix) {
			continue
		}
		keys = append(keys, k)
	}
	// Steps whose every op failed before a response have a .total counter
	// but no histogram.
	for k := range ev.Counters {
		if base, ok := strings.CutSuffix(k, ".total"); ok && strings.HasSuffix(base, "_nano") {
			keys = append(keys, base)
		}
	}
	slices.Sort(keys)
	for _, k := range keys {
		first := strings.Index(k, ".")
		last := strings.LastIndex(k, ".")
		if first < 0 || last <= first {
			continue
		}
		add(k, k[:first], k[first+1:last], k[last+1:])
	}
	// A step of the plan that never ran (every journey ended before it)
	// has no series at all; list it anyway, with no requests, so the
	// tables show every step the plan has rather than silently fewer.
	if ev.Plan != nil {
		have := map[[2]string]bool{}
		for _, s := range out {
			have[[2]string{s.scenario, s.step}] = true
		}
		for _, m := range ev.Plan.GetMetrics() {
			if m == nil || m.GetMeasure() != "latency_nano" || m.GetStep() == "" {
				continue
			}
			id := [2]string{m.GetScenario(), m.GetStep()}
			key := m.GetScenario() + "." + m.GetStep() + "." + m.GetMeasure()
			if have[id] || !isStepKey(key) {
				continue
			}
			have[id] = true
			seen[key] = true
			out = append(out, stepSeries{key, m.GetScenario(), m.GetStep(), m.GetMeasure()})
		}
	}
	return out
}

// stepStat is one step's run totals.
type stepStat struct {
	stepSeries
	h           *hdr.Histogram
	ok          *hdr.Histogram
	count, errs uint64
}

func stepStats(ev *Evidence, steps []stepSeries) []stepStat {
	out := make([]stepStat, 0, len(steps))
	for _, s := range steps {
		st := stepStat{stepSeries: s, h: ev.Histograms[s.key], ok: ev.Histograms[record.OKPrefix+s.key], count: ev.Counters[s.key+".total"], errs: ev.Counters[s.key+".errors"]}
		if st.h != nil && st.h.TotalCount() == 0 {
			st.h = nil
		}
		if st.count == 0 && st.h != nil {
			st.count = uint64(st.h.TotalCount())
		}
		out = append(out, st)
	}
	return out
}

// countedSteps keeps one series per scenario step for request and error
// totals: the engine counts every op into each measure's .total/.errors,
// so a step measured twice (latency_nano plus, say, ttfb_nano) would
// otherwise count its requests twice. The latency_nano series is used, as
// in mergeSteps; a step without one (older evidence that only measured plan
// metrics) uses its first series.
func countedSteps(steps []stepStat) []stepStat {
	type stepID struct{ scenario, step string }
	at := map[stepID]int{}
	var out []stepStat
	for _, s := range steps {
		id := stepID{s.scenario, s.step}
		i, ok := at[id]
		switch {
		case !ok:
			at[id] = len(out)
			out = append(out, s)
		case s.measure == "latency_nano" && out[i].measure != "latency_nano":
			out[i] = s
		}
	}
	return out
}

// mergeSteps merges intended-to-completion latency only. Service and TTFB
// are different measurements of the same operations, never extra requests.
func mergeSteps(hists map[string]*hdr.Histogram, steps []stepSeries) *hdr.Histogram {
	var out *hdr.Histogram
	for _, s := range steps {
		h := hists[s.key]
		if s.measure != "latency_nano" || h == nil || h.TotalCount() == 0 {
			continue
		}
		if out == nil {
			out = iev.NewLatencyHistogram()
		}
		out.Merge(h)
	}
	return out
}

// scenarioStat is one scenario's journeys and requests.
type scenarioStat struct {
	Name string
	// HaveJourneys is false for older evidence without per-scenario
	// journey counters.
	HaveJourneys                   bool
	Completed, Failed, Interrupted uint64
	Duration                       *hdr.Histogram
	Requests, Errors               uint64
	Steps                          int
}

func (s scenarioStat) started() uint64 { return s.Completed + s.Failed + s.Interrupted }

// scenarioNames lists scenarios in plan-metric order, then by name, from
// every place a scenario name appears.
func scenarioNames(ev *Evidence, steps []stepSeries) []string {
	var names []string
	seen := map[string]bool{}
	add := func(n string) {
		if n != "" && !seen[n] {
			seen[n] = true
			names = append(names, n)
		}
	}
	if ev.Plan != nil {
		for _, m := range ev.Plan.GetMetrics() {
			add(m.GetScenario())
		}
	}
	for _, s := range steps {
		add(s.scenario)
	}
	var rest []string
	for k := range ev.Counters {
		if r, ok := strings.CutPrefix(k, "journeys."); ok {
			if i := strings.LastIndex(r, "."); i > 0 {
				rest = append(rest, r[:i])
			}
		}
	}
	for k := range ev.Histograms {
		if sc, ok := strings.CutPrefix(k, journeyHist); ok {
			rest = append(rest, sc)
		}
	}
	for sc := range scenarioBytes(ev.Counters) {
		rest = append(rest, sc)
	}
	slices.Sort(rest)
	for _, n := range rest {
		add(n)
	}
	return names
}

func scenarioStats(ev *Evidence, steps []stepStat) []scenarioStat {
	ss := make([]stepSeries, len(steps))
	for i, s := range steps {
		ss[i] = s.stepSeries
	}
	c := ev.Counters
	counted := countedSteps(steps)
	var out []scenarioStat
	for _, n := range scenarioNames(ev, ss) {
		st := scenarioStat{Name: n}
		for _, o := range []string{"completed", "failed", "interrupted"} {
			if _, ok := c["journeys."+n+"."+o]; ok {
				st.HaveJourneys = true
			}
		}
		st.Completed, st.Failed, st.Interrupted = c["journeys."+n+".completed"], c["journeys."+n+".failed"], c["journeys."+n+".interrupted"]
		if h := ev.Histograms[journeyHist+n]; h != nil && h.TotalCount() > 0 {
			st.Duration = h
		}
		for _, s := range counted {
			if s.scenario == n {
				st.Requests += s.count
				st.Errors += s.errs
				st.Steps++
			}
		}
		out = append(out, st)
	}
	// Older evidence: one scenario takes the run's journey totals.
	if len(out) == 1 && !out[0].HaveJourneys {
		if j := journeyTotals(ev); j.Started > 0 {
			out[0].HaveJourneys = true
			out[0].Completed, out[0].Failed, out[0].Interrupted = j.Completed, j.Failed, j.Interrupted
		}
	}
	return out
}

// journeyTotals are the run's journey outcomes from the best source the
// evidence has: per-scenario counters, run.json, then journeys.pb.
func journeyTotals(ev *Evidence) JourneyTotals {
	var t JourneyTotals
	per := false
	for k, v := range ev.Counters {
		r, ok := strings.CutPrefix(k, "journeys.")
		if !ok {
			continue
		}
		per = true
		switch {
		case strings.HasSuffix(r, ".completed"):
			t.Completed += v
		case strings.HasSuffix(r, ".failed"):
			t.Failed += v
		case strings.HasSuffix(r, ".interrupted"):
			t.Interrupted += v
		}
	}
	if per {
		t.Started = t.Completed + t.Failed + t.Interrupted
		if t.Interrupted == 0 {
			t.Interrupted = ev.Counters["interrupted"]
			t.Started += t.Interrupted
		}
		return t
	}
	if r := ev.RunJourneys; r != nil {
		return *r
	}
	if j := ev.Journeys; j != nil {
		return JourneyTotals{Started: j.GetJourneysStarted(), Completed: j.GetJourneysCompleted(), Failed: j.GetJourneysFailed(), Interrupted: j.GetJourneysInterrupted()}
	}
	return t
}

// checkStat is one soft check's pass count.
type checkStat struct {
	Name        string
	Total, Pass uint64
}

func (c checkStat) failed() uint64 { return c.Total - min(c.Pass, c.Total) }

// checkStats lists checks.<name>.total/.pass counters by name; the
// aggregate (checks.total) is returned separately.
func checkStats(c map[string]uint64) (all checkStat, each []checkStat) {
	all = checkStat{Name: "all checks", Total: c["checks.total"], Pass: c["checks.pass"]}
	for k := range c {
		if n, ok := strings.CutPrefix(k, "checks."); ok {
			if n, ok := strings.CutSuffix(n, ".total"); ok && n != "" {
				each = append(each, checkStat{Name: n, Total: c["checks."+n+".total"], Pass: c["checks."+n+".pass"]})
			}
		}
	}
	slices.SortFunc(each, func(a, b checkStat) int { return strings.Compare(a.Name, b.Name) })
	if all.Total == 0 {
		for _, e := range each {
			all.Total += e.Total
			all.Pass += e.Pass
		}
	}
	return all, each
}

// reasonInput gathers what reasons.Compute needs from Evidence.
func reasonInput(ev *Evidence) reasons.Input {
	j := journeyTotals(ev)
	in := reasons.Input{
		ExitCode: ev.Report.ExitCode, Validity: ev.Report.Validity, Objectives: ev.Report.Objectives,
		Counters: ev.Counters, JourneysStarted: j.Started, JourneysFailed: j.Failed, JourneysInterrupted: j.Interrupted,
		Failovers: ev.Failovers,
	}
	for _, w := range ev.Workers {
		if !w.Uploaded && !w.Evicted {
			in.MissingWorkers = append(in.MissingWorkers, w.ID)
		}
	}
	return in
}

// apdex scores a latency histogram against T: satisfied at or under T,
// tolerating up to 4T, frustrated above. Failed requests count as
// frustrated: satisfied and tolerating are scaled by the success share.
// A bucket is classified by its lowest equivalent value, so the bucket
// holding T (or 4T) counts as at or under it, as with Prometheus le.
//
// With ok, the success-only copy of the series (record.OKPrefix), the score
// is exact: satisfied and tolerating come from successes alone, over every
// request. Without it (evidence from older builds) failures are assumed
// to sit in h, so a fast failure counts as satisfied before the scaling.
func apdex(h, ok *hdr.Histogram, t time.Duration, errs, total uint64) float64 {
	n := h.TotalCount()
	if n == 0 {
		return 0
	}
	if ok != nil {
		sat, tol := apdexCounts(ok, t)
		den := float64(max(total, uint64(n)))
		return (float64(sat) + float64(tol)/2) / den
	}
	sat, tol := apdexCounts(h, t)
	score := (float64(sat) + float64(tol)/2) / float64(n)
	if total > 0 && errs > 0 {
		score *= 1 - math.Min(1, float64(errs)/float64(total))
	}
	return score
}

// apdexCounts splits h into satisfied (at or under t) and tolerating (at
// or under 4t) samples.
func apdexCounts(h *hdr.Histogram, t time.Duration) (sat, tol int64) {
	for _, bar := range h.Distribution() {
		if bar.Count == 0 {
			continue
		}
		switch {
		case bar.From <= int64(t):
			sat += bar.Count
		case bar.From <= 4*int64(t):
			tol += bar.Count
		}
	}
	return sat, tol
}

// okSteps merges the success-only copies of the steps' latency series, or
// nil when the evidence has none (an older build).
func okSteps(hists map[string]*hdr.Histogram, steps []stepSeries) *hdr.Histogram {
	var out *hdr.Histogram
	for _, s := range steps {
		if s.measure != "latency_nano" {
			continue
		}
		h := hists[record.OKPrefix+s.key]
		if h == nil {
			if hists[s.key] != nil && hists[s.key].TotalCount() > 0 {
				return nil
			}
			continue
		}
		if out == nil {
			out = iev.NewLatencyHistogram()
		}
		out.Merge(h)
	}
	return out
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

// objectiveLimit is an objective drawn on a latency chart.
type objectiveLimit struct {
	key        string // the step series it applies to
	stat       string
	pct        float64 // percentile, or -1 for max/mean/min
	ms         float64
	from, to   float64 // window, seconds; to 0 = open
	label      string
	passed     bool
	comparison string
}

// objectiveLimits lists latency objectives by the step series they bound.
func objectiveLimits(ev *Evidence) []objectiveLimit {
	var out []objectiveLimit
	for i := range ev.Report.Objectives {
		o := &ev.Report.Objectives[i]
		stat := o.GetStatistic()
		if statisticUnitOf(stat) != humanize.UnitNanos {
			continue
		}
		base, window, _ := strings.Cut(o.GetMetricKey(), "@")
		l := objectiveLimit{key: base, stat: stat, pct: statPct(stat), ms: o.GetLimit() / 1e6, passed: o.GetPassed(), comparison: o.GetComparison()}
		if window != "" {
			f, t, _ := strings.Cut(window, "..")
			if d, err := time.ParseDuration(f); err == nil {
				l.from = d.Seconds()
			}
			if d, err := time.ParseDuration(t); err == nil {
				l.to = d.Seconds()
			}
		}
		l.label = statLabel(stat) + " " + cmpSymbol(o.GetComparison()) + " " + fmtMs(o.GetLimit())
		out = append(out, l)
	}
	return out
}

// statPct maps "p95" to 95, "p999" to 99.9; -1 for non-percentiles.
func statPct(stat string) float64 {
	n, ok := strings.CutPrefix(stat, "p")
	if !ok {
		return -1
	}
	v, err := strconv.ParseFloat(n, 64)
	if err != nil {
		return -1
	}
	for v > 100 { // p999 = 99.9, p9999 = 99.99
		v /= 10
	}
	return v
}
