// Package slo evaluates service level objectives the SRE way: an SLI as
// good events over valid events, an objective (the target fraction), the
// error budget the objective leaves, how much of it the run consumed, and
// how fast it burned, over the whole run and over sliding windows.
//
// An SLO is declared in the scenario YAML (slos:) and compiled into a plan
// Threshold whose statistic names it (see Spec.Statistic), so the plan
// contract stays as it is, the plan digest covers the SLO, and the verdict
// judges it like any threshold in standalone and fleet runs. The report
// side reads the SLO back from the objective records, so a merged fleet
// directory (which has no plan) still gets its SLO section.
package slo

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
)

// SLI kinds.
const (
	// Availability: good events are operations (or journeys) that
	// succeeded.
	Availability = "availability"
	// Latency: good events succeeded within the latency threshold.
	Latency = "latency"
)

// Statistic prefixes. An enforced SLO is the run's SLA: missing it fails
// the run (exit 1). A report-only SLO is evaluated and reported, but its
// objective record always passes.
const (
	enforcedPrefix = "slo:"
	reportPrefix   = "slo-report:"
)

// JourneyPrefix starts the series key of a scenario-scoped SLO, whose events
// are the scenario's journeys rather than one step's operations. It is the
// scenario's journey duration histogram key.
const JourneyPrefix = "journey_nano:"

var nameRE = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)

// ValidName reports whether name can name an SLO.
func ValidName(name string) bool { return nameRE.MatchString(name) }

// Spec is one SLO as the plan carries it in a threshold's statistic. The
// objective is the threshold's limit and the scope its metric.
type Spec struct {
	Name string
	// SLI is Availability or Latency.
	SLI string
	// Threshold is the latency bound of a Latency SLI.
	Threshold time.Duration
	// Enforced makes the SLO an SLA: a miss fails the run.
	Enforced bool
}

// Statistic encodes s as a threshold statistic:
// slo:availability:<name> or slo:latency:<nanoseconds>:<name>, with
// slo-report: in place of slo: when the SLO is report-only.
func (s Spec) Statistic() string {
	p := enforcedPrefix
	if !s.Enforced {
		p = reportPrefix
	}
	if s.SLI == Latency {
		return p + Latency + ":" + strconv.FormatInt(int64(s.Threshold), 10) + ":" + s.Name
	}
	return p + Availability + ":" + s.Name
}

// IsStatistic reports whether stat is an SLO statistic, valid or not.
func IsStatistic(stat string) bool {
	return strings.HasPrefix(stat, enforcedPrefix) || strings.HasPrefix(stat, reportPrefix)
}

// Parse decodes a threshold statistic written by Spec.Statistic.
func Parse(stat string) (Spec, bool) {
	var s Spec
	rest, ok := strings.CutPrefix(stat, enforcedPrefix)
	if ok {
		s.Enforced = true
	} else if rest, ok = strings.CutPrefix(stat, reportPrefix); !ok {
		return Spec{}, false
	}
	kind, rest, ok := strings.Cut(rest, ":")
	if !ok {
		return Spec{}, false
	}
	switch kind {
	case Availability:
		s.SLI, s.Name = Availability, rest
	case Latency:
		ns, name, ok := strings.Cut(rest, ":")
		if !ok {
			return Spec{}, false
		}
		n, err := strconv.ParseInt(ns, 10, 64)
		if err != nil || n <= 0 {
			return Spec{}, false
		}
		s.SLI, s.Threshold, s.Name = Latency, time.Duration(n), name
	default:
		return Spec{}, false
	}
	if !ValidName(s.Name) {
		return Spec{}, false
	}
	return s, true
}

// Source is evidence an SLI is counted from: run totals or one interval.
type Source struct {
	Counters   map[string]uint64
	Histograms map[string]*hdr.Histogram
}

// Count returns the SLI's good and valid events over series in src.
//
// series is a step's latency series ("<scenario>.<step>.latency_nano",
// possibly windowed "...@30s..") or a scenario's journeys
// (JourneyPrefix + scenario). Valid events are the step's operations, or
// the scenario's completed and failed journeys (interrupted journeys are
// left out, as the hard end cut them). A failed event is never good. For a
// latency SLI a good event also finished within the threshold; the
// histograms hold failed events too, so good is the count within the
// threshold less the failures, a lower bound that never overstates the SLI.
// The count within the threshold leaves out the histogram bucket that
// straddles it (about 0.1% wide), so it is conservative as well.
func Count(spec Spec, series string, src Source) (good, valid uint64) {
	var bad uint64
	hist := series
	if scen, ok := strings.CutPrefix(series, JourneyPrefix); ok {
		ok := src.Counters["journeys."+scen+".completed"]
		bad = src.Counters["journeys."+scen+".failed"]
		valid = ok + bad
	} else {
		valid = src.Counters[series+".total"]
		bad = min(src.Counters[series+".errors"], valid)
	}
	if valid == 0 {
		return 0, 0
	}
	if spec.SLI != Latency {
		return valid - bad, valid
	}
	if n, ok := src.Counters[GoodKey(series, spec.Threshold)]; ok {
		// Recorded by the run: ops that succeeded within the threshold.
		return min(n, valid), valid
	}
	// Evidence from before that counter: a lower bound from the histogram.
	within := WithinCount(src.Histograms[hist], spec.Threshold)
	if within <= bad {
		return 0, valid
	}
	return min(within-bad, valid), valid
}

// GoodKey is the counter of a series' operations that succeeded within
// limit, which a run records for each latency SLO.
func GoodKey(series string, limit time.Duration) string {
	return series + ".slo_good." + strconv.FormatInt(int64(limit), 10)
}

// WithinCount is how many of h's samples are certainly at or under limit:
// the buckets whose highest equivalent value is at most limit.
func WithinCount(h *hdr.Histogram, limit time.Duration) uint64 {
	if h == nil || h.TotalCount() == 0 {
		return 0
	}
	if h.Max() <= int64(limit) {
		return uint64(h.TotalCount())
	}
	var n int64
	for _, b := range h.Distribution() {
		if b.To > int64(limit) {
			break
		}
		n += b.Count
	}
	return uint64(n)
}

// Describe renders a spec's SLI for people: "99.9% of checkout / pay
// succeed" and so on, with the objective as a fraction.
func Describe(spec Spec, series string, objective float64) string {
	scope := ScopeLabel(series)
	pct := FormatObjective(objective)
	if spec.SLI == Latency {
		return fmt.Sprintf("%s of %s succeed within %s", pct, scope, spec.Threshold)
	}
	return fmt.Sprintf("%s of %s succeed", pct, scope)
}

// ScopeLabel names an SLO's scope: "checkout / pay" for a step, "checkout
// journeys" for a scenario, with a window suffix when it has one.
func ScopeLabel(series string) string {
	base, window, _ := strings.Cut(series, "@")
	var out string
	if scen, ok := strings.CutPrefix(base, JourneyPrefix); ok {
		out = scen + " journeys"
	} else {
		base = strings.TrimSuffix(base, ".latency_nano")
		if i := strings.Index(base, "."); i > 0 {
			out = base[:i] + " / " + base[i+1:]
		} else {
			out = base
		}
	}
	if window != "" {
		out += " (" + window + ")"
	}
	return out
}

// FormatObjective shows a fraction as a percentage with as many decimals
// as it needs: 0.999 is "99.9%", 0.99 "99%".
func FormatObjective(f float64) string {
	return strconv.FormatFloat(math.Round(f*1e8)/1e6, 'f', -1, 64) + "%"
}

// UncoveredFailures is how many failed journeys should fail the run on
// their own. Without SLOs any failed journey fails a passing run (exit 1).
// An SLO declares how many failures a scenario may have, its error budget,
// so the failed journeys of a scenario with an SLO (on the scenario or on
// one of its steps, enforced or report-only) are judged by that SLO and do
// not fail the run by themselves. Failed journeys of other scenarios still
// do. failed is the run's total; counters hold journeys.<scenario>.failed.
func UncoveredFailures(plan *planv0.Plan, counters map[string]uint64, failed uint64) uint64 {
	covered := map[string]bool{}
	metrics := plan.GetMetrics()
	for _, th := range plan.GetThresholds() {
		if !IsStatistic(th.GetStatistic()) {
			continue
		}
		if id := int(th.GetMetricId()); id < len(metrics) && metrics[id] != nil {
			covered[metrics[id].GetScenario()] = true
		}
	}
	if len(covered) == 0 {
		return failed
	}
	var tolerated uint64
	for scen := range covered {
		tolerated += counters["journeys."+scen+".failed"]
	}
	if tolerated >= failed {
		return 0
	}
	return failed - tolerated
}
