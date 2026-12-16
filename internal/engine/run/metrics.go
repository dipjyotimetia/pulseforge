package run

import (
	"slices"
	"time"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/interp"
	"github.com/dipjyotimetia/typhon/internal/engine/record"
	"github.com/dipjyotimetia/typhon/internal/engine/slo"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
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
	key string
	// okKey is the success-only copy of a latency_nano series (APDEX),
	// empty for other measures.
	okKey   string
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
	// good are the series' latency SLO thresholds: an op that succeeded
	// within one adds to its counter (slo.GoodKey), so the SLO reads the
	// exact number of good events rather than a bound from the histogram,
	// which holds failed ops too.
	good []sloGood
}

type sloGood struct {
	limit int64
	key   string
}

// addSLO makes the series count successes within limit.
func (k *countKeys) addSLO(series string, limit int64) {
	key := slo.GoodKey(series, time.Duration(limit))
	for _, g := range k.good {
		if g.key == key {
			return
		}
	}
	k.good = append(k.good, sloGood{limit: limit, key: key})
}

// countGood adds one timed op to the series' SLO counters. A failed or
// slow op adds zero, so the counter exists once the series has an op.
func countGood(tx record.Tx, keys countKeys, v int64, ok bool) {
	for _, g := range keys.good {
		if ok && v <= g.limit {
			tx.Add(g.key, 1)
		} else {
			tx.Add(g.key, 0)
		}
	}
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
		if m.GetMeasure() == "latency_nano" {
			series[i].okKey = record.OKPrefix + metricKey(m)
		}
		r.all = append(r.all, series[i])
	}
	for _, th := range plan.GetThresholds() {
		id := th.GetMetricId()
		if int(id) < len(series) && series[id] != nil {
			if spec, ok := slo.Parse(th.GetStatistic()); ok && spec.SLI == slo.Latency && th.GetWindow() == "" {
				series[id].keys.addSLO(series[id].key, int64(spec.Threshold))
			}
		}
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
		if spec, ok := slo.Parse(th.GetStatistic()); ok && spec.SLI == slo.Latency {
			for i := range ms.windows {
				if ms.windows[i].series == name {
					ms.windows[i].keys.addSLO(name, int64(spec.Threshold))
				}
			}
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
