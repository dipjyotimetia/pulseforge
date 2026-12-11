package verdict

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
)

// Gate is a validity limit on one counter signal.
type Gate struct {
	Comparison string
	Limit      float64
}

// Input is a finished run plus the gates and objective plan to judge.
type Input struct {
	Plan       *planv0.Plan
	Counters   map[string]uint64
	Histograms map[string]*hdr.Histogram
	Gates      map[string]Gate
}

// Report is the validity-then-objective verdict.
// Exit codes: 0 pass, 1 objective fail, 2 invalid, 3 tool error.
type Report struct {
	Validity      []evidencev0.ValidityRecord
	Objectives    []evidencev0.ObjectiveRecord
	ExitCode      int
	Invalid       bool
	ObjectiveFail bool
}

// DefaultGates are the TIMING.md starting limits. Rates are fractions of scheduled.
func DefaultGates() map[string]Gate {
	return map[string]Gate{
		"missed_arrival_rate":                {Comparison: "lte", Limit: 0.001},
		"p99_scheduler_lag":                  {Comparison: "lte", Limit: 2_000_000},
		"in_flight_ceiling_hit":              {Comparison: "lte", Limit: 0},
		"adapter_backpressure_time_fraction": {Comparison: "lte", Limit: 0.01},
	}
}

// Evaluate judges validity gates first, then objective thresholds.
// A failed validity gate forces exit code 2 even when an objective also fails.
// An unknown objective statistic forces exit code 3 when validity passed.
func Evaluate(in Input) Report {
	validity := make([]evidencev0.ValidityRecord, 0)
	signals := make([]string, 0, len(in.Gates))
	for sig := range in.Gates {
		signals = append(signals, sig)
	}
	sort.Strings(signals)

	invalid := false
	for _, sig := range signals {
		g := in.Gates[sig]
		observed := gateObserved(sig, in)
		cmp := normalizeComparison(g.Comparison)
		passed := compare(cmp, observed, g.Limit)
		if !passed {
			invalid = true
		}
		validity = append(validity, evidencev0.ValidityRecord{
			Signal:     sig,
			Observed:   observed,
			Limit:      g.Limit,
			Comparison: cmp,
			Passed:     passed,
		})
	}

	objectives := make([]evidencev0.ObjectiveRecord, 0)
	objectiveFail := false
	toolError := false
	var thresholds []*planv0.Threshold
	if in.Plan != nil {
		thresholds = in.Plan.GetThresholds()
	}
	for i := range thresholds {
		th := thresholds[i]
		if th == nil {
			toolError = true
			continue
		}
		key, keyOK := metricKey(in.Plan, th.GetMetricId())
		cmp := normalizeComparison(th.GetComparison())
		stat := th.GetStatistic()
		if !keyOK {
			toolError = true
			objectives = append(objectives, evidencev0.ObjectiveRecord{
				ThresholdId: uint32(i),
				Statistic:   stat,
				Limit:       th.GetLimit(),
				Comparison:  cmp,
				Passed:      false,
			})
			continue
		}
		series := SeriesName(key, th.GetWindow())
		observed, known, empty := statistic(stat, series, in)
		if _, werr := ParseWindow(th.GetWindow()); werr != nil {
			known = false
		}
		if !known || !KnownComparison(cmp) {
			toolError = true
			objectives = append(objectives, evidencev0.ObjectiveRecord{
				ThresholdId: uint32(i),
				MetricKey:   series,
				Statistic:   stat,
				Limit:       th.GetLimit(),
				Comparison:  cmp,
				Passed:      false,
			})
			continue
		}
		if empty {
			// No samples: a latency objective cannot pass on nothing.
			objectiveFail = true
			objectives = append(objectives, evidencev0.ObjectiveRecord{
				ThresholdId: uint32(i),
				MetricKey:   series,
				Statistic:   stat,
				Limit:       th.GetLimit(),
				Comparison:  cmp,
				Passed:      false,
			})
			continue
		}
		passed := compare(cmp, observed, th.GetLimit())
		if !passed {
			objectiveFail = true
		}
		objectives = append(objectives, evidencev0.ObjectiveRecord{
			ThresholdId: uint32(i),
			MetricKey:   series,
			Statistic:   stat,
			Observed:    observed,
			Limit:       th.GetLimit(),
			Comparison:  cmp,
			Passed:      passed,
		})
	}

	exit := 0
	switch {
	case invalid:
		exit = 2
	case toolError:
		exit = 3
	case objectiveFail:
		exit = 1
	}
	return Report{
		Validity:      validity,
		Objectives:    objectives,
		ExitCode:      exit,
		Invalid:       invalid,
		ObjectiveFail: objectiveFail,
	}
}

// Statistics lists the threshold statistics Evaluate understands.
// Percentiles, min, max and mean read the metric's histogram (nanoseconds
// for time measures). count is operations measured, errors is failed
// operations and error_rate is errors over all operations of the step.
var Statistics = []string{"count", "errors", "error_rate", "min", "max", "mean", "p50", "p75", "p90", "p95", "p99", "p999"}

// KnownStatistic reports whether stat is in Statistics.
func KnownStatistic(stat string) bool {
	for _, s := range Statistics {
		if s == stat {
			return true
		}
	}
	return false
}

// KnownComparison reports whether a (normalized) comparison is supported.
func KnownComparison(cmp string) bool {
	switch normalizeComparison(cmp) {
	case "lte", "lt", "gte", "gt":
		return true
	}
	return false
}

// SeriesName is the recorder series a threshold reads: the metric key, or
// the key restricted to a time window ("key@10s..").
func SeriesName(key, window string) string {
	if window == "" {
		return key
	}
	return key + "@" + window
}

var percentiles = map[string]float64{"p50": 50, "p75": 75, "p90": 90, "p95": 95, "p99": 99, "p999": 99.9}

// statistic computes stat over series. known is false for an unsupported
// statistic; empty is true when there is nothing to compute it over.
func statistic(stat, series string, in Input) (observed float64, known, empty bool) {
	var h *hdr.Histogram
	if in.Histograms != nil {
		h = in.Histograms[series]
	}
	switch stat {
	case "count":
		return float64(in.Counters[series]), true, false
	case "errors":
		return float64(in.Counters[series+".errors"]), true, false
	case "error_rate":
		total := in.Counters[series+".total"]
		if total == 0 {
			return 0, true, true
		}
		return float64(in.Counters[series+".errors"]) / float64(total), true, false
	}
	if !KnownStatistic(stat) {
		return 0, false, false
	}
	if h == nil || h.TotalCount() == 0 {
		return 0, true, true
	}
	switch stat {
	case "min":
		return float64(h.Min()), true, false
	case "max":
		return float64(h.Max()), true, false
	case "mean":
		return h.Mean(), true, false
	}
	return float64(h.ValueAtPercentile(percentiles[stat])), true, false
}

// KnownSignal reports whether sig is a validity signal Evaluate can judge:
// one of the computed signals, or a counter the engine writes. Any other
// signal would read an absent counter as zero and always pass.
func KnownSignal(sig string) bool {
	switch sig {
	case "missed_arrival_rate", "p99_scheduler_lag", "adapter_backpressure_time_fraction":
		return true
	}
	for _, c := range gateCounters {
		if sig == c {
			return true
		}
	}
	for _, p := range gateCounterPrefixes {
		if strings.HasPrefix(sig, p) && len(sig) > len(p) {
			return true
		}
	}
	return false
}

// gateCounters are counters a validity gate may name.
var gateCounters = []string{
	"in_flight_ceiling_hit", "credit_starvation", "socket_errors", "missed", "missed_arrival",
	"dropped", "paused", "interrupted", "arrivals.truncated", "ops.failed", "ops.errors",
	"scheduled", "dispatched", "completed",
}

var gateCounterPrefixes = []string{"missed_arrival.", "ops.failed.", "ops.status."}

// MinLagSamples is the sample count below which p99 is just the largest
// sample. Under it the lag gate judges the second-largest sample, so one
// cold-start outlier cannot invalidate a short or light run.
const MinLagSamples = 100

func lagObserved(h *hdr.Histogram) float64 {
	if h == nil || h.TotalCount() == 0 {
		return 0
	}
	n := h.TotalCount()
	if n >= MinLagSamples {
		return float64(h.ValueAtPercentile(99))
	}
	if n == 1 {
		return float64(h.Max())
	}
	// The highest value at or below rank n-1.
	return float64(h.ValueAtPercentile(100 * float64(n-1) / float64(n)))
}

func gateObserved(sig string, in Input) float64 {
	switch sig {
	case "missed_arrival_rate":
		sched := in.Counters["scheduled"]
		if sched == 0 {
			return 0
		}
		return float64(in.Counters["missed"]) / float64(sched)
	case "p99_scheduler_lag":
		var h *hdr.Histogram
		if in.Histograms != nil {
			h = in.Histograms["scheduler_lag_nano"]
		}
		return lagObserved(h)
	case "adapter_backpressure_time_fraction":
		sched := in.Counters["scheduled"]
		if sched == 0 {
			return 0
		}
		if v, ok := in.Counters["adapter_backpressure_time_fraction"]; ok {
			return float64(v) / float64(sched)
		}
		return float64(in.Counters["credit_starvation"]) / float64(sched)
	default:
		return float64(in.Counters[sig])
	}
}

func metricKey(plan *planv0.Plan, id uint32) (string, bool) {
	if plan == nil || int(id) >= len(plan.GetMetrics()) {
		return "", false
	}
	m := plan.Metrics[id]
	if m == nil {
		return "", false
	}
	return m.GetScenario() + "." + m.GetStep() + "." + m.GetMeasure(), true
}

func normalizeComparison(s string) string {
	switch s {
	case "<=", "lte":
		return "lte"
	case "<", "lt":
		return "lt"
	case ">=", "gte":
		return "gte"
	case ">", "gt":
		return "gt"
	default:
		return s
	}
}

func compare(op string, observed, limit float64) bool {
	switch op {
	case "lte":
		return observed <= limit
	case "lt":
		return observed < limit
	case "gte":
		return observed >= limit
	case "gt":
		return observed > limit
	default:
		return false
	}
}

type summaryDoc struct {
	SchemaVersion string                       `json:"schema_version"`
	ExitCode      int                          `json:"exit_code"`
	Invalid       bool                         `json:"invalid"`
	ObjectiveFail bool                         `json:"objective_fail"`
	Validity      []evidencev0.ValidityRecord  `json:"validity"`
	Objectives    []evidencev0.ObjectiveRecord `json:"objectives"`
}

// SummaryJSON is a byte-stable evidence/v0 summary for CI parsers.
func (r Report) SummaryJSON() ([]byte, error) {
	validity := r.Validity
	if validity == nil {
		validity = []evidencev0.ValidityRecord{}
	}
	objectives := r.Objectives
	if objectives == nil {
		objectives = []evidencev0.ObjectiveRecord{}
	}
	doc := summaryDoc{
		SchemaVersion: "evidence/v0",
		ExitCode:      r.ExitCode,
		Invalid:       r.Invalid,
		ObjectiveFail: r.ObjectiveFail,
		Validity:      validity,
		Objectives:    objectives,
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(doc); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// Window is a span of a run, measured from its start: [From, To). A zero
// To runs to the end.
type Window struct {
	From, To time.Duration
}

// Contains reports whether an offset from the run start is inside w.
func (w Window) Contains(off time.Duration) bool {
	return off >= w.From && (w.To == 0 || off < w.To)
}

// ParseWindow reads a threshold window: "" (the whole run), "FROM..",
// or "FROM..TO", with Go durations ("30s..", "1m..5m"). Excluding a warm-up
// is "30s..".
func ParseWindow(s string) (Window, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return Window{}, nil
	}
	from, to, ok := strings.Cut(s, "..")
	if !ok {
		return Window{}, fmt.Errorf("window %q: want FROM.. or FROM..TO, such as 30s.. to skip a 30s warm-up", s)
	}
	var w Window
	if from != "" {
		d, err := time.ParseDuration(from)
		if err != nil || d < 0 {
			return Window{}, fmt.Errorf("window %q: bad start", s)
		}
		w.From = d
	}
	if to != "" {
		d, err := time.ParseDuration(to)
		if err != nil || d <= w.From {
			return Window{}, fmt.Errorf("window %q: end must be a duration after the start", s)
		}
		w.To = d
	}
	return w, nil
}
