package compiler

import (
	"fmt"
	"strings"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
)

// Warnings are findings in a compiled plan that do not stop it from running
// but are likely not what the author meant. Callers print them; they are
// not diagnostics, so Compile still succeeds.
//
// closed:N is a fixed batch: all N arrivals are intended at the start of the
// run, a burst at t=0, and none after. It is not a closed loop. For N users
// that repeat the journey, write users: {count: N} instead.
func Warnings(plan *planv0.Plan) []string {
	var out []string
	for i, sc := range plan.GetScenarios() {
		model := sc.GetWorkloadModel()
		body, _, _ := strings.Cut(model, ",")
		if n, ok := strings.CutPrefix(body, "closed:"); ok {
			out = append(out, fmt.Sprintf(
				"scenario %d: workload %s sends all %s arrivals at once at the start of the run (a burst at t=0), not a closed loop; use users: {count: %s} for users that repeat the journey",
				i, model, n, n))
		}
	}
	return out
}
