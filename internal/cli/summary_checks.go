package cli

import (
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/dipjyotimetia/pulseforge/internal/engine/run"
)

// writeFailures prints why journeys failed: each reason's total, then the
// steps it happened at, most frequent first.
func writeFailures(w io.Writer, c map[string]uint64) {
	type entry struct {
		name string
		n    uint64
	}
	totals := map[string]uint64{}
	at := map[string][]entry{}
	for k, v := range c {
		rest, ok := strings.CutPrefix(k, run.FailurePrefix)
		if !ok || rest == "" {
			continue
		}
		reason, step, hasStep := strings.Cut(rest, "@")
		if hasStep {
			at[reason] = append(at[reason], entry{step, v})
		} else {
			totals[reason] = v
		}
	}
	if len(totals) == 0 {
		return
	}
	reasons := make([]string, 0, len(totals))
	for r := range totals {
		reasons = append(reasons, r)
	}
	sort.Slice(reasons, func(i, j int) bool {
		if totals[reasons[i]] != totals[reasons[j]] {
			return totals[reasons[i]] > totals[reasons[j]]
		}
		return reasons[i] < reasons[j]
	})
	parts := make([]string, len(reasons))
	for i, r := range reasons {
		parts[i] = fmt.Sprintf("%s=%d", r, totals[r])
	}
	fmt.Fprintf(w, "failures     %s\n", strings.Join(parts, ", "))
	for _, r := range reasons {
		steps := at[r]
		sort.Slice(steps, func(i, j int) bool {
			if steps[i].n != steps[j].n {
				return steps[i].n > steps[j].n
			}
			return steps[i].name < steps[j].name
		})
		for _, e := range steps {
			fmt.Fprintf(w, "               %s at %s: %d\n", r, e.name, e.n)
		}
	}
}

// writeChecks prints the soft-check pass rate, overall and per check.
func writeChecks(w io.Writer, c map[string]uint64) {
	total := c[run.CheckSeries("")+".total"]
	if total == 0 {
		return
	}
	fmt.Fprintf(w, "checks       %s\n", passLine(c[run.CheckSeries("")+".pass"], total))
	prefix := run.CheckSeries("") + "."
	var names []string
	for k := range c {
		if rest, ok := strings.CutPrefix(k, prefix); ok {
			if name, ok := strings.CutSuffix(rest, ".total"); ok && name != "" {
				names = append(names, name)
			}
		}
	}
	sort.Strings(names)
	width := 0
	for _, n := range names {
		width = max(width, len(n))
	}
	for _, n := range names {
		series := run.CheckSeries(n)
		mark := "ok  "
		if c[series+".pass"] < c[series+".total"] {
			mark = "FAIL"
		}
		fmt.Fprintf(w, "  %s %-*s %s\n", mark, width, n, passLine(c[series+".pass"], c[series+".total"]))
	}
}

func passLine(pass, total uint64) string {
	return fmt.Sprintf("%.1f%% (%d/%d)", 100*float64(pass)/float64(total), pass, total)
}
