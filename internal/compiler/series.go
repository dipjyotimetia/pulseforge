package compiler

import (
	"fmt"
	"github.com/dipjyotimetia/pulseforge/internal/engine/verdict"
	"unicode"
)

// maxSeriesKey is the longest evidence series a bundle can hold: each
// histogram is written as histograms/<series>.pb, one file name of at most
// 255 bytes (run.maxSeriesKey).
const maxSeriesKey = 255 - len(".pb")

// journeySeriesPrefix starts a scenario's journey-duration series.
const journeySeriesPrefix = "journey_nano:"

// seriesNameError reports why a scenario or step name cannot be part of an
// evidence series name: series are file names in the bundle.
func seriesNameError(kind, name string) error {
	for _, r := range name {
		switch {
		case r == '/' || r == '\\':
			return fmt.Errorf("%s name %q may not contain %q (it names the evidence files of the run)", kind, name, r)
		case unicode.IsControl(r):
			return fmt.Errorf("%s name %q may not contain control character %U", kind, name, r)
		}
	}
	return nil
}

// longestMeasure is the length of the longest metric measure name.
func longestMeasure() int {
	n := 0
	for _, m := range Measures {
		n = max(n, len(m))
	}
	return n
}

// checkSeriesNames refuses metric (scenario, step) names that cannot be
// written as evidence series, or whose series "<scenario>.<step>.<measure>"
// coincide with another step's: the bundle would either fail to be written
// after the load was sent, or merge two steps' measurements.
func (b *builder) checkSeriesNames(metricsNode *yNode) {
	window := map[int]int{} // metric index -> longest "@window" suffix
	for _, th := range b.plan.Thresholds {
		if w := th.GetWindow(); w != "" {
			id := int(th.GetMetricId())
			window[id] = max(window[id], len("@")+len(w))
		}
	}
	type pair = [2]string
	owner := map[string]pair{}
	reported := map[pair]bool{}
	for i, m := range b.plan.Metrics {
		if m.GetMeasure() == checkMeasure || m.GetMeasure() == verdict.JourneyMeasure {
			// Neither is a step series: checks are keyed by name, an SLO's
			// journeys by scenario.
			continue
		}
		p := pair{m.GetScenario(), m.GetStep()}
		if reported[p] {
			continue
		}
		at, field := metricsNode, fmt.Sprintf("metrics[%d]", i)
		if idx, ok := b.stepByName[p]; ok && idx < len(b.emitted) {
			e := b.emitted[idx]
			at, field = e.posNode(), e.field
		} else if n, ok := b.unboundMetric[i]; ok {
			at = n
		} else if m.GetStep() != "" {
			// A generated name for an unnamed op step.
			for j := range b.emitted {
				e := b.emitted[j]
				if e.step != nil && e.step.GetMetricId() == uint32(i+1) {
					at, field = e.posNode(), e.field
					break
				}
			}
		}
		if err := seriesNameError("step", m.GetStep()); err != nil {
			reported[p] = true
			b.diagf(at, "PF009", field, "%v", err)
			continue
		}
		key := m.GetScenario() + "." + m.GetStep()
		if l := len(key) + len(".") + longestMeasure() + window[i]; l > maxSeriesKey {
			reported[p] = true
			b.diagf(at, "PF009", field, "scenario and step names are too long: the evidence series %q is %d bytes, the limit is %d", key+".<measure>", l, maxSeriesKey)
			continue
		}
		if prev, ok := owner[key]; ok && prev != p {
			reported[p] = true
			b.diagf(at, "PF009", field, "step %q of scenario %q and step %q of scenario %q share the evidence series %q; rename one of them", p[1], p[0], prev[1], prev[0], key+".<measure>")
			continue
		}
		owner[key] = p
	}
}

// checkScenarioName reports a scenario name that cannot name its evidence
// series.
func (b *builder) checkScenarioName(n *yNode, field, name string) {
	if err := seriesNameError("scenario", name); err != nil {
		b.diagf(n, "PF009", field, "%v", err)
		return
	}
	if l := len(journeySeriesPrefix) + len(name); l > maxSeriesKey {
		b.diagf(n, "PF009", field, "scenario name is too long: the evidence series %q is %d bytes, the limit is %d", journeySeriesPrefix+"<scenario>", l, maxSeriesKey)
	}
}
