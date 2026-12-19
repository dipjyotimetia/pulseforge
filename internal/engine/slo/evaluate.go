package slo

import (
	"math"
	"slices"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
)

// Alert is a multi-window burn-rate alert, after the Google SRE workbook:
// it fires when the burn rate over a long window and over a short window
// inside it (1/12 of the long one) are both at least Factor. The factors are
// the workbook's (14.4x pages, 6x opens a ticket): a rate that high in
// production would spend a 30-day budget in about 2 or 5 days. The workbook
// sizes its windows against that 30-day period; a test run is far shorter,
// so the windows here are fractions of the run (LongFraction), small enough
// that an alert can fire on a run whose SLO is still met. A fast alert that
// fires has spent at least Factor x LongFraction (40%) of the run's budget
// within its window, a slow one at least 50%.
type Alert struct {
	Name         string
	LongFraction float64
	Factor       float64
}

// Alerts are the two workbook pairs scaled to the run: a fast burn (14.4x,
// the page alert) over 1/36 of the run, and a slow burn (6x, the ticket
// alert) over 1/12 of it.
var Alerts = []Alert{
	{Name: "fast", LongFraction: 1.0 / 36, Factor: 14.4},
	{Name: "slow", LongFraction: 1.0 / 12, Factor: 6},
}

// MinWindowEvents is the fewest valid events a window needs before its burn
// rate is judged: a handful of requests make the rate noise.
const MinWindowEvents = 10

// Result is one SLO evaluated over a run.
type Result struct {
	Name string `json:"name"`
	// SLI is availability or latency.
	SLI string `json:"sli"`
	// Scope is what the SLO covers, for people: "checkout / pay" or
	// "checkout journeys".
	Scope string `json:"scope"`
	// Series is the evidence series it was counted from.
	Series string `json:"series"`
	// Description is the SLO as a sentence.
	Description string `json:"description"`
	// ThresholdMs is a latency SLI's bound.
	ThresholdMs float64 `json:"threshold_ms,omitempty"`
	// Objective is the target fraction of good events (0.999).
	Objective float64 `json:"objective"`
	// Enforced SLOs are the run's SLA: a miss fails the run.
	Enforced bool `json:"enforced"`
	// NoData is set when the run had no valid event for the SLI.
	NoData bool   `json:"no_data,omitempty"`
	Good   uint64 `json:"good"`
	Valid  uint64 `json:"valid"`
	Bad    uint64 `json:"bad"`
	// Attained is good over valid.
	Attained float64 `json:"attained"`
	// Met is whether Attained reached the objective.
	Met bool `json:"met"`
	// ErrorBudget is how many bad events the objective allowed:
	// (1 - objective) x valid.
	ErrorBudget float64 `json:"error_budget"`
	// BudgetConsumed is bad events over the error budget: 1 is the whole
	// budget, above 1 overspent.
	BudgetConsumed float64 `json:"budget_consumed"`
	// BudgetRemaining is 1 - BudgetConsumed, negative when overspent.
	BudgetRemaining float64 `json:"budget_remaining"`
	// BurnRate is the run's error rate over the rate the objective allows;
	// 1 spends exactly the budget over the run. Over the whole run it
	// equals BudgetConsumed.
	BurnRate float64 `json:"burn_rate"`
	// BudgetExhaustedAtS is when, in seconds from the run's start, the
	// bad events so far first exceeded the run's whole budget.
	BudgetExhaustedAtS *float64 `json:"budget_exhausted_at_s,omitempty"`
	// Alerts are the multi-window burn-rate alerts.
	Alerts []AlertResult `json:"alerts,omitempty"`
	// Burn is the burn rate per interval, for charts.
	Burn []BurnPoint `json:"burn,omitempty"`
}

// AlertResult is one multi-window alert over the run.
type AlertResult struct {
	Name    string  `json:"name"`
	Factor  float64 `json:"factor"`
	LongS   float64 `json:"long_window_s"`
	ShortS  float64 `json:"short_window_s"`
	Peak    float64 `json:"peak_burn_rate"`
	Fired   bool    `json:"fired"`
	FiredAt float64 `json:"fired_at_s,omitempty"`
}

// BurnPoint is one interval's burn rate. OffsetS is the interval's end, in
// seconds from the run's start.
type BurnPoint struct {
	OffsetS  float64 `json:"offset_s"`
	BurnRate float64 `json:"burn_rate"`
	Valid    uint64  `json:"valid"`
}

// Evaluate finds the SLOs among a run's objective records and evaluates
// each over the run totals and its intervals (which may be empty: the
// burn-over-time fields are then left out).
func Evaluate(records []evidencev0.ObjectiveRecord, totals Source, intervals []iev.Interval) []Result {
	var out []Result
	for i := range records {
		rec := &records[i]
		spec, ok := Parse(rec.GetStatistic())
		if !ok {
			continue
		}
		out = append(out, evaluate(spec, rec.GetMetricKey(), rec.GetLimit(), totals, intervals))
	}
	return out
}

func evaluate(spec Spec, series string, objective float64, totals Source, intervals []iev.Interval) Result {
	r := Result{
		Name:        spec.Name,
		SLI:         spec.SLI,
		Scope:       ScopeLabel(series),
		Series:      series,
		Description: Describe(spec, series, objective),
		Objective:   objective,
		Enforced:    spec.Enforced,
	}
	if spec.SLI == Latency {
		r.ThresholdMs = float64(spec.Threshold) / float64(time.Millisecond)
	}
	r.Good, r.Valid = Count(spec, series, totals)
	if r.Valid == 0 {
		r.NoData = true
		return r
	}
	r.Bad = r.Valid - r.Good
	r.Attained = float64(r.Good) / float64(r.Valid)
	r.Met = r.Attained >= objective
	budget := 1 - objective
	errorBudget := budget * float64(r.Valid)
	r.ErrorBudget = round6(errorBudget)
	r.BurnRate = round6(burn(r.Bad, r.Valid, budget))
	r.BudgetConsumed = r.BurnRate
	r.BudgetRemaining = round6(1 - r.BudgetConsumed)
	r.Attained = round6(r.Attained)
	if len(intervals) == 0 {
		return r
	}

	start := intervals[0].Start
	bad := make([]uint64, len(intervals))
	valid := make([]uint64, len(intervals))
	widths := make([]time.Duration, 0, len(intervals))
	var cum uint64
	for i, iv := range intervals {
		g, v := Count(spec, series, intervalSource(spec, series, iv))
		bad[i], valid[i] = v-g, v
		widths = append(widths, iv.End.Sub(iv.Start))
		off := iv.End.Sub(start).Seconds()
		r.Burn = append(r.Burn, BurnPoint{OffsetS: round3(off), BurnRate: round3(burn(bad[i], v, budget)), Valid: v})
		cum += bad[i]
		if r.BudgetExhaustedAtS == nil && float64(cum) > errorBudget {
			at := round3(off)
			r.BudgetExhaustedAtS = &at
		}
	}
	slices.Sort(widths)
	width := widths[len(widths)/2]
	runLen := intervals[len(intervals)-1].End.Sub(start)
	if width <= 0 || runLen <= 0 {
		return r
	}
	for _, a := range Alerts {
		long := max(1, int(math.Round(float64(runLen)*a.LongFraction/float64(width))))
		short := max(1, int(math.Round(float64(long)/12)))
		res := AlertResult{Name: a.Name, Factor: a.Factor, LongS: round3((time.Duration(long) * width).Seconds()), ShortS: round3((time.Duration(short) * width).Seconds())}
		for i := range intervals {
			lb, lv := windowSum(bad, valid, i, long)
			sb, sv := windowSum(bad, valid, i, short)
			if lv < MinWindowEvents || sv < MinWindowEvents {
				continue
			}
			both := min(burn(lb, lv, budget), burn(sb, sv, budget))
			if both > res.Peak {
				res.Peak = both
			}
			if !res.Fired && both >= a.Factor {
				res.Fired = true
				res.FiredAt = round3(intervals[i].End.Sub(start).Seconds())
			}
		}
		res.Peak = round3(res.Peak)
		r.Alerts = append(r.Alerts, res)
	}
	return r
}

// windowSum sums the k intervals ending at i.
func windowSum(bad, valid []uint64, i, k int) (b, v uint64) {
	for j := max(0, i-k+1); j <= i; j++ {
		b += bad[j]
		v += valid[j]
	}
	return b, v
}

// burn is the error rate over the allowed rate.
func burn(bad, valid uint64, budget float64) float64 {
	if valid == 0 || budget <= 0 {
		return 0
	}
	return float64(bad) / float64(valid) / budget
}

func round3(f float64) float64 { return math.Round(f*1000) / 1000 }

func round6(f float64) float64 { return math.Round(f*1e6) / 1e6 }

// intervalSource is one interval as a Source. Count reads a histogram only
// for a latency SLI whose evidence predates the slo_good counter, so only
// then is the interval's sparse histogram of series made dense.
func intervalSource(spec Spec, series string, iv iev.Interval) Source {
	src := Source{Counters: iv.Counters}
	if spec.SLI != Latency {
		return src
	}
	if _, ok := iv.Counters[GoodKey(series, spec.Threshold)]; ok {
		return src
	}
	if p := iv.Histograms[series]; p != nil {
		src.Histograms = map[string]*hdr.Histogram{series: iev.Dense(p)}
	}
	return src
}

// IntervalSeries is the histogram series Evaluate may read from intervals:
// the series of the SLOs among records. Readers of an evidence directory
// pass it to evidence.ReadIntervals so they decode nothing else.
func IntervalSeries(records []evidencev0.ObjectiveRecord) func(string) bool {
	keys := map[string]bool{}
	for i := range records {
		if _, ok := Parse(records[i].GetStatistic()); ok {
			keys[records[i].GetMetricKey()] = true
		}
	}
	return func(k string) bool { return keys[k] }
}
