package run

import (
	"slices"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/interp"
	"github.com/dipjyotimetia/pulseforge/internal/engine/record"
	"github.com/dipjyotimetia/pulseforge/internal/engine/verdict"
)

// metricRouter maps an operation to the metric series it feeds.
//
// The compiler binds each metric to the step it names through the step's
// 1-based metric_id. An op feeds every metric that names the same scenario
// and step as its step's metric (one step can carry several measures).
// Plans with metrics but no bound step (compiled before binding existed, or
// built by hand) fall back to recording every op into every metric, which
// is only correct for single-metric plans.
type metricRouter struct {
	all          []*metricSeries
	byStep       map[uint32][]*metricSeries
	legacy       bool
	checkWindows map[string][]windowSeries
}

// metricSeries is one plan metric: its key, what it measures and the time
// windows its thresholds read.
type metricSeries struct {
	key     string
	keys    countKeys
	measure string
	windows []windowSeries
}

type windowSeries struct {
	series string
	keys   countKeys
	win    verdict.Window
}

// countKeys are a series' prebuilt counter names, so the hot path does not
// build strings per op.
type countKeys struct {
	total, errors string
}

func countKeysFor(series string) countKeys {
	return countKeys{total: series + ".total", errors: series + ".errors"}
}

// value is what the metric measures for one op, in nanoseconds.
func (m *metricSeries) value(op interp.OpSample) (int64, bool) {
	switch m.measure {
	case "service_nano":
		if op.Dispatched <= 0 || op.Completed < op.Dispatched {
			return 0, false
		}
		return op.Completed - op.Dispatched, true
	case "ttfb_nano":
		if op.Dispatched <= 0 || op.FirstByte < op.Dispatched {
			return 0, false
		}
		return op.FirstByte - op.Dispatched, true
	default:
		return op.Completed - op.Intended, true
	}
}

func (m *metricSeries) observe(tx record.Tx, series string, v int64) {
	tx.Add(series, 1)
	tx.Observe(series, v)
}

// count tallies every op of the metric's step, so error_rate can be judged.
func (m *metricSeries) count(tx record.Tx, keys countKeys, ok bool) {
	tx.Add(keys.total, 1)
	if !ok {
		tx.Add(keys.errors, 1)
	}
}

func newMetricRouter(plan *planv0.Plan) metricRouter {
	r := metricRouter{byStep: map[uint32][]*metricSeries{}}
	metrics := plan.GetMetrics()
	series := make([]*metricSeries, len(metrics))
	for i, m := range metrics {
		if m == nil || m.GetMeasure() == CheckMeasure || m.GetMeasure() == verdict.JourneyMeasure {
			// Check metrics are fed by recordChecks, journey metrics by
			// the journey counters, not by ops.
			continue
		}
		series[i] = &metricSeries{key: metricKey(m), keys: countKeysFor(metricKey(m)), measure: m.GetMeasure()}
		r.all = append(r.all, series[i])
	}
	for _, th := range plan.GetThresholds() {
		id := th.GetMetricId()
		if th.GetWindow() == "" || int(id) >= len(series) {
			continue
		}
		w, err := verdict.ParseWindow(th.GetWindow())
		if err != nil {
			continue
		}
		if series[id] == nil {
			if metrics[id].GetMeasure() != CheckMeasure {
				continue
			}
			if r.checkWindows == nil {
				r.checkWindows = make(map[string][]windowSeries)
			}
			check := metrics[id].GetStep()
			name := verdict.CheckSeries(check, th.GetWindow())
			if !slices.ContainsFunc(r.checkWindows[check], func(x windowSeries) bool { return x.series == name }) {
				r.checkWindows[check] = append(r.checkWindows[check], windowSeries{series: name, win: w})
			}
			continue
		}
		ms := series[id]
		name := verdict.SeriesName(ms.key, th.GetWindow())
		dup := false
		for _, have := range ms.windows {
			dup = dup || have.series == name
		}
		if !dup {
			ms.windows = append(ms.windows, windowSeries{series: name, keys: countKeysFor(name), win: w})
		}
	}
	bound := false
	for _, st := range plan.GetSteps() {
		id := st.GetMetricId()
		if id == 0 || int(id) > len(metrics) || metrics[id-1] == nil {
			continue
		}
		bound = true
		if _, done := r.byStep[id]; done {
			continue
		}
		head := metrics[id-1]
		for i, m := range metrics {
			if m != nil && m.GetScenario() == head.GetScenario() && m.GetStep() == head.GetStep() {
				r.byStep[id] = append(r.byStep[id], series[i])
			}
		}
	}
	r.legacy = !bound && len(r.all) > 0
	return r
}

func (r metricRouter) forOp(metricID uint32) []*metricSeries {
	if r.legacy {
		return r.all
	}
	return r.byStep[metricID]
}

func metricKey(m *planv0.MetricDef) string {
	return m.GetScenario() + "." + m.GetStep() + "." + m.GetMeasure()
}
