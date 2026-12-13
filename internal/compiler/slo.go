package compiler

import (
	"fmt"
	"math"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/slo"
	"github.com/dipjyotimetia/pulseforge/internal/engine/verdict"
)

// buildSLOs lowers the slos: block. Each SLO becomes a threshold whose
// statistic names it (slo.Spec.Statistic), comparison gte and limit the
// objective, appended after every other threshold and metric so a plan
// without slos: compiles to the same bytes and digest as before:
//
//	slos:
//	  - name: checkout-availability
//	    scenario: checkout
//	    step: pay            # omit to judge the scenario's journeys
//	    sli: availability    # or latency
//	    objective: 99.9%
//	  - name: checkout-latency
//	    scenario: checkout
//	    step: pay
//	    sli: latency
//	    threshold: 300ms     # good means succeeded within this
//	    objective: 99%
//	    window: "30s.."      # optional, step SLOs only
//	    enforce: false       # report only; default true: a miss fails the run
//
// It runs after measureEveryOp, so every op step already has its
// latency_nano metric to point at.
func (b *builder) buildSLOs(doc *yNode) {
	n := doc.get("slos")
	if n == nil {
		return
	}
	if n.kind != ySeq {
		b.diagf(n, "PF009", "slos", "slos must be a sequence")
		return
	}
	allowed := map[string]bool{
		"name": true, "scenario": true, "step": true, "sli": true,
		"objective": true, "threshold": true, "window": true, "enforce": true,
	}
	seen := map[string]bool{}
	for i, item := range n.items {
		field := fmt.Sprintf("slos[%d]", i)
		if item == nil || item.kind != yMap {
			b.diagf(item, "PF009", field, "slo must be a mapping")
			continue
		}
		b.unknownKeys(item, field, allowed)
		th, ok := b.lowerSLO(item, field, seen)
		if ok {
			b.plan.Thresholds = append(b.plan.Thresholds, th)
		}
	}
}

func (b *builder) lowerSLO(item *yNode, field string, seen map[string]bool) (*planv0.Threshold, bool) {
	var name, scen, step, sli, window string
	if !b.takeString(item, "name", field, &name) ||
		!b.takeString(item, "scenario", field, &scen) ||
		!b.takeString(item, "step", field, &step) ||
		!b.takeString(item, "sli", field, &sli) ||
		!b.takeString(item, "window", field, &window) {
		return nil, false
	}
	if !slo.ValidName(name) {
		b.diagf(item, "PF009", field+".name", "slo name %q must be 1 to 64 letters, digits, '.', '_' or '-'", name)
		return nil, false
	}
	if seen[name] {
		b.diagf(item.get("name"), "PF009", field+".name", "slo %q is declared twice", name)
		return nil, false
	}
	seen[name] = true
	spec := slo.Spec{Name: name, SLI: sli, Enforced: true}
	if en := item.get("enforce"); en != nil {
		if en.kind != yBool {
			b.diagf(en, "PF009", field+".enforce", "enforce must be true or false")
			return nil, false
		}
		spec.Enforced = en.boolV
	}
	switch sli {
	case slo.Availability:
		if item.get("threshold") != nil {
			b.diagf(item.get("threshold"), "PF009", field+".threshold", "an availability slo has no threshold; use sli: latency for a latency bound")
			return nil, false
		}
	case slo.Latency:
		tn := item.get("threshold")
		s, isStr := tn.str()
		d, err := time.ParseDuration(s)
		if !isStr || err != nil || d <= 0 {
			b.diagf(cmpNode(tn, item), "PF009", field+".threshold", "a latency slo needs threshold: a duration such as 300ms")
			return nil, false
		}
		spec.Threshold = d
	default:
		b.diagf(cmpNode(item.get("sli"), item), "PF009", field+".sli", "sli must be availability or latency, not %q", sli)
		return nil, false
	}
	objective, ok := b.sloObjective(item, field)
	if !ok {
		return nil, false
	}
	if _, err := verdict.ParseWindow(window); err != nil {
		b.diagf(item.get("window"), "PF009", field+".window", "%v", err)
		return nil, false
	}
	if !b.scenarioDeclared(scen) {
		b.diagf(cmpNode(item.get("scenario"), item), "PF009", field+".scenario", "slo %s names no scenario %q", name, scen)
		return nil, false
	}
	var id uint32
	if step == "" {
		if window != "" {
			b.diagf(item.get("window"), "PF009", field+".window", "a window needs a step: a scenario's journeys are judged over the whole run")
			return nil, false
		}
		id = b.journeyMetric(scen)
	} else {
		found := false
		for i, m := range b.plan.Metrics {
			if m.GetScenario() == scen && m.GetStep() == step && m.GetMeasure() == "latency_nano" {
				id, found = uint32(i), true
				break
			}
		}
		if !found {
			b.diagf(item.get("step"), "PF009", field+".step", "slo %s names no op step %q in scenario %q", name, step, scen)
			return nil, false
		}
	}
	return &planv0.Threshold{
		MetricId:   id,
		Statistic:  spec.Statistic(),
		Comparison: "gte",
		Limit:      objective,
		Window:     window,
	}, true
}

// sloObjective reads objective: a percentage (99.9%) or a fraction, above 0
// and below 1. 100% leaves no error budget, which SRE practice rules out.
func (b *builder) sloObjective(item *yNode, field string) (float64, bool) {
	on := item.get("objective")
	f, ok := on.float64()
	if !ok {
		if s, isStr := on.str(); isStr {
			var kind limitKind
			f, kind, ok = parseLimit(s)
			ok = ok && kind != limitDuration
		}
	}
	if !ok || !(f > 0 && f < 1) {
		b.diagf(cmpNode(on, item), "PF009", field+".objective", "objective must be a percentage above 0%% and below 100%% (99.9%%) or a fraction such as 0.999")
		return 0, false
	}
	// 99.9% parses as 0.9990000000000001; keep the objective as written.
	return math.Round(f*1e12) / 1e12, true
}

func (b *builder) scenarioDeclared(name string) bool {
	if name == "" {
		return false
	}
	for _, sc := range b.scenarioNames {
		if sc == name {
			return true
		}
	}
	return false
}

// journeyMetric returns the index of scen's journeys metric, adding it.
func (b *builder) journeyMetric(scen string) uint32 {
	for i, m := range b.plan.Metrics {
		if m.GetScenario() == scen && m.GetMeasure() == verdict.JourneyMeasure {
			return uint32(i)
		}
	}
	b.plan.Metrics = append(b.plan.Metrics, &planv0.MetricDef{Scenario: scen, Measure: verdict.JourneyMeasure})
	return uint32(len(b.plan.Metrics) - 1)
}

// cmpNode is n, or at when n is absent, for diagnostics.
func cmpNode(n, at *yNode) *yNode {
	if n != nil {
		return n
	}
	return at
}
