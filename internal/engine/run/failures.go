package run

import (
	"fmt"
	"strings"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/interp"
	"github.com/dipjyotimetia/pulseforge/internal/engine/verdict"
)

// CheckMeasure is the MetricDef measure of a soft-check metric. A metric
// with this measure and no step is every check of the run; with a step it
// is the check of that name. Thresholds read its "rate" statistic.
const CheckMeasure = "checks"

// Counter names for journey failures and soft checks. They land in the
// summary's counters, so they are part of the evidence:
//
//	journey.failed.<reason>            journeys that failed for reason
//	journey.failed.<reason>@<step>     the same, at one step
//	checks / checks.total / checks.pass   every check evaluation
//	checks.<name>.total / .pass        one check
const (
	FailurePrefix = "journey.failed."
	ChecksSeries  = "checks"
)

// FailureCounter is the counter for a journey failure reason at a step.
// An empty step names the reason's total.
func FailureCounter(reason, step string) string {
	if step == "" {
		return FailurePrefix + reason
	}
	return FailurePrefix + reason + "@" + step
}

// CheckSeries is the series of one named check, or of all checks when name
// is empty.
func CheckSeries(name string) string {
	return verdict.CheckSeries(name, "")
}

// failureReason maps the interpreter's failure detail onto a stable reason.
func failureReason(detail string, err error) string {
	if err != nil {
		return "engine_error"
	}
	switch detail {
	case "assert":
		return "assert"
	case "capture_missing":
		return "capture_missing"
	case "capture limit":
		return "capture_limit"
	case "adapter":
		return "op_failed"
	case "await timeout":
		return "await_timeout"
	case "cel", "cel budget":
		return "expr_error"
	case "bind":
		return "bind"
	case "fork":
		return "fork_failed"
	case "":
		return "op_failed"
	default:
		return strings.ReplaceAll(detail, " ", "_")
	}
}

// counterAdder is a recorder, or a recorder transaction (record.Tx).
type counterAdder interface{ Add(name string, n uint64) }

// recordFailure counts why a journey failed and at which step.
func recordFailure(rec counterAdder, plan *planv0.Plan, res interp.Result, err error) {
	reason := failureReason(res.Reason, err)
	rec.Add(FailureCounter(reason, ""), 1)
	if label := StepLabel(plan, res.FailPC); label != "" && err == nil && res.Reason != "" {
		rec.Add(FailureCounter(reason, label), 1)
	}
}

// recordChecks uses the same intended-start offset as operation thresholds.
// Named series only emit suffixed counters. A bare checks.pass or checks.total
// would overwrite the aggregate when a check is named pass or total.
func (r *runner) recordChecks(rec counterAdder, checks []interp.CheckSample, offset time.Duration) {
	for _, c := range checks {
		rec.Add(ChecksSeries, 1)
		for _, name := range [2]string{"", c.Name} {
			addCheck(rec, CheckSeries(name), c.Pass)
			for _, w := range r.keys.checkWindows[name] {
				if w.win.Contains(offset) {
					addCheck(rec, w.series, c.Pass)
				}
			}
		}
	}
}

func addCheck(rec counterAdder, series string, pass bool) {
	rec.Add(series+".total", 1)
	if pass {
		rec.Add(series+".pass", 1)
	}
}

// StepLabel names a plan step for people: the step's name when the plan
// carries it (a named assert or check, or a step a metric measures), with
// its source location.
func StepLabel(plan *planv0.Plan, pc uint32) string {
	steps := plan.GetSteps()
	if int(pc) >= len(steps) || steps[pc] == nil {
		return ""
	}
	st := steps[pc]
	name := ""
	if st.GetOpcode() == planv0.Opcode_ASSERT {
		if n, ok := strings.CutPrefix(st.GetKind(), "assert:"); ok {
			name = n
		} else if n, ok := strings.CutPrefix(st.GetKind(), interp.CheckKindPrefix); ok {
			name = n
		}
	}
	if name == "" && st.GetMetricId() > 0 && int(st.GetMetricId()) <= len(plan.GetMetrics()) {
		name = plan.GetMetrics()[st.GetMetricId()-1].GetStep()
	}
	loc := ""
	for _, e := range plan.GetSourceMap() {
		if e.GetStepId() == pc {
			loc = fmt.Sprintf("%s:%d", e.GetFile(), e.GetLine())
			break
		}
	}
	switch {
	case name != "" && loc != "":
		return name + " (" + loc + ")"
	case name != "":
		return name
	case loc != "":
		return loc
	default:
		return fmt.Sprintf("step %d", pc)
	}
}
