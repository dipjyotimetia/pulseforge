package compiler

import (
	"strings"
	"testing"
)

// A limit must be in the statistic's unit. "p95 <= 5%" used to become
// p95 <= 0.05ns (always fails) and "error_rate < 500ms" error_rate < 5e8
// (always passes); both, and a duration on a count, are now refused.
func TestThresholdUnitMismatchRefused(t *testing.T) {
	for _, tc := range []struct{ stat, limit string }{
		{"p95", "5%"},
		{"max", "50%"},
		{"error_rate", "500ms"},
		{"error_rate", "150%"},
		{"count", "2s"},
		{"errors", "1%"},
	} {
		body := objBase + "metrics:\n  - {scenario: s, step: get}\nthresholds:\n  - {metric: 0, statistic: " + tc.stat + ", comparison: lte, limit: \"" + tc.limit + "\"}\n"
		diags, err := compileDoc(t, body)
		found := false
		for _, d := range diags {
			found = found || strings.Contains(d.Error(), "limit")
		}
		if !found {
			t.Errorf("statistic %s with limit %q compiled without a diagnostic (err=%v)", tc.stat, tc.limit, err)
		}
	}
}

func TestThresholdUnitRules(t *testing.T) {
	m := "metrics:\n  - {scenario: s, step: get}\nthresholds:\n"
	// A ratio given as a bare number must lie in [0,1].
	wantDiag(t, objBase+m+"  - {metric: 0, statistic: error_rate, comparison: lte, limit: 5}\n", "out of range")
	wantDiag(t, objBase+m+"  - {metric: 0, statistic: error_rate, comparison: lte, limit: -0.1}\n", "out of range")
	wantDiag(t, objBase+m+"  - {metric: 0, statistic: error_rate, comparison: lte, limit: 10ms}\n", "is a duration")
	wantDiag(t, objBase+m+"  - {metric: 0, statistic: p99, comparison: lte, limit: 1%}\n", "is a percentage")
	wantDiag(t, objBase+m+"  - {metric: 0, statistic: count, comparison: gte, limit: 10%}\n", "plain number")

	// Limits in the right unit still compile.
	ok := objBase + m +
		"  - {metric: 0, statistic: p99, comparison: lte, limit: 250ms}\n" +
		"  - {metric: 0, statistic: error_rate, comparison: lte, limit: 1%}\n" +
		"  - {metric: 0, statistic: error_rate, comparison: lte, limit: 100%}\n" +
		"  - {metric: 0, statistic: error_rate, comparison: lte, limit: 0}\n" +
		"  - {metric: 0, statistic: error_rate, comparison: lte, limit: 1}\n" +
		"  - {metric: 0, statistic: count, comparison: gte, limit: 10}\n" +
		"  - {metric: 0, statistic: errors, comparison: lte, limit: 0}\n"
	if diags, err := compileDoc(t, ok); err != nil {
		t.Fatalf("well-unitted thresholds refused: %v %v", err, diags)
	}
}
