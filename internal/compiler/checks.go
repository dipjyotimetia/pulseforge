package compiler

import (
	"fmt"
	"strings"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
)

// Soft checks record pass or fail without failing the journey:
//
//	- name: has token
//	  check: 'slot0 != ""'
//
// or, on an op step, a list run right after the operation:
//
//	checks:
//	  - {name: has token, expr: 'slot0 != ""'}
//	  - 'slot1 == "ok"'          # named by its expression
//
// A check lowers to an ASSERT step whose kind is "check:<name>". The engine
// counts it into the "checks" series instead of failing the journey; a
// threshold reads the pass fraction with metric: checks (or checks.<name>)
// and statistic: rate.

// checkKindPrefix mirrors interp.CheckKindPrefix.
const checkKindPrefix = "check:"

// checkMeasure mirrors run.CheckMeasure.
const checkMeasure = "checks"

func (b *builder) emitCheck(n *yNode, field, name string, slots uint32) {
	s, ok := n.str()
	if n == nil || !ok || strings.TrimSpace(s) == "" {
		b.diagf(n, "PF009", field, "check must be a string expression")
		return
	}
	if name == "" {
		name = strings.TrimSpace(s)
	}
	b.addCheckStep(s, name, n, field, name, slots)
}

// emitOpChecks lowers an op step's checks: list into check steps that run
// after the operation.
func (b *builder) emitOpChecks(n *yNode, field string, slots uint32) {
	c := n.get("checks")
	if c == nil {
		return
	}
	field += ".checks"
	if c.kind != ySeq {
		b.diagf(c, "PF009", field, "checks must be a sequence of expressions or {name, expr} mappings")
		return
	}
	for i, item := range c.items {
		f := fmt.Sprintf("%s[%d]", field, i)
		if s, ok := item.str(); ok {
			b.addCheckStep(s, strings.TrimSpace(s), item, f, "", slots)
			continue
		}
		if item == nil || item.kind != yMap {
			b.diagf(item, "PF009", f, "check must be an expression or a {name, expr} mapping")
			continue
		}
		if k := firstUnknown(item, "name", "expr"); k != "" {
			b.diagf(item.vals[k], "PF009", f+"."+k, "unknown field %q", k)
			continue
		}
		expr, ok := item.get("expr").str()
		if !ok || strings.TrimSpace(expr) == "" {
			b.diagf(item, "PF009", f+".expr", "check requires expr")
			continue
		}
		name := strings.TrimSpace(expr)
		if nn := item.get("name"); nn != nil {
			s, ok := nn.str()
			if !ok || s == "" {
				b.diagf(nn, "PF009", f+".name", "check name must be a non-empty string")
				continue
			}
			name = s
		}
		b.addCheckStep(expr, name, item, f+".expr", "", slots)
	}
}

func (b *builder) addCheckStep(expr, checkName string, n *yNode, field, stepName string, slots uint32) {
	st := &planv0.Step{Opcode: planv0.Opcode_ASSERT, Kind: checkKindPrefix + checkName}
	if id, ok := b.compileExpr(expr, slots, n, field); ok {
		st.ExprId = id
	}
	if b.checkNames == nil {
		b.checkNames = map[string]bool{}
	}
	b.checkNames[checkName] = true
	b.addStep(st, n, field, stepName)
}

// checkThresholdMetric resolves a threshold's metric written as "checks"
// (every check) or "checks.<name>" (one check) to a metric index, adding
// the metric definition the first time.
func (b *builder) checkThresholdMetric(mn *yNode, field string) (uint32, bool) {
	s, _ := mn.str()
	name := ""
	if s != checkMeasure {
		rest, ok := strings.CutPrefix(s, checkMeasure+".")
		if !ok || rest == "" {
			b.diagf(mn, "PF009", field, "metric must be an index into metrics, \"checks\" or \"checks.<name>\"")
			return 0, false
		}
		if !b.checkNames[rest] {
			b.diagf(mn, "PF006", field, "no check is named %q", rest)
			return 0, false
		}
		name = rest
	} else if len(b.checkNames) == 0 {
		b.diagf(mn, "PF006", field, "metric checks needs at least one check step, or the threshold could not be judged")
		return 0, false
	}
	for i, m := range b.plan.Metrics {
		if m.GetMeasure() == checkMeasure && m.GetStep() == name && m.GetScenario() == "" {
			return uint32(i), true
		}
	}
	b.plan.Metrics = append(b.plan.Metrics, &planv0.MetricDef{Step: name, Measure: checkMeasure})
	return uint32(len(b.plan.Metrics) - 1), true
}

// checkThresholdStatistic refuses statistics that mean nothing for the
// metric: rate is only for checks, and checks have only rate and count.
func (b *builder) checkThresholdStatistic(item *yNode, field string, metricID uint32, stat string) bool {
	isCheck := int(metricID) < len(b.plan.Metrics) && b.plan.Metrics[metricID].GetMeasure() == checkMeasure
	switch {
	case isCheck && stat != "rate" && stat != "count":
		b.diagf(item.get("statistic"), "PF009", field+".statistic", "statistic %q does not apply to checks (want rate or count)", stat)
		return false
	case !isCheck && stat == "rate":
		b.diagf(item.get("statistic"), "PF009", field+".statistic", "statistic rate applies only to metric checks; use error_rate for a step")
		return false
	}
	return true
}
