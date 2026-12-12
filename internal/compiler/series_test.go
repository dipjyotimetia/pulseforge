package compiler

import (
	"strings"
	"testing"
)

// A step or scenario name that cannot be part of an evidence file name
// ('/', '\', a control character, or too long) passed validate before; the
// run then sent its load and failed to write its evidence (bundle: invalid
// histogram series, or file name too long). The compiler refuses them.
func TestSeriesUnsafeNamesRefused(t *testing.T) {
	long := strings.Repeat("y", 250)
	tests := []struct {
		name, scenario, step, msg string
	}{
		{"slash in step", "s", "GET /items", "may not contain"},
		{"backslash in step", "s", `a\\b`, "may not contain"},
		{"control char in step", "s", `a\tb`, "control character"},
		{"long step", "s", long, "too long"},
		{"slash in scenario", "a/b", "g", "may not contain"},
		{"long scenario", long, "g", "too long"},
		{"long pair", strings.Repeat("s", 120), strings.Repeat("g", 120), "too long"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			src := "name: n\nscenarios:\n  - name: \"" + tt.scenario + "\"\n    workload: constant:5/s\n    steps:\n" +
				"      - name: \"" + tt.step + "\"\n        op: http\n        kind: get\n        url: http://127.0.0.1:1/items\n" +
				"      - end: true\n"
			_, diags, err := compileChecksDoc(t, src)
			if err == nil {
				t.Fatalf("compiled; the run would lose its evidence")
			}
			if !hasDiag(diags, "PF009", tt.msg) {
				t.Fatalf("want PF009 %q, got %v", tt.msg, diags)
			}
		})
	}
}

// A windowed threshold adds "@<window>" to its series, which counts
// toward the length limit too.
func TestWindowedSeriesLength(t *testing.T) {
	src := "name: n\nscenarios:\n  - name: " + strings.Repeat("s", 100) + "\n    workload: constant:5/s\n    steps:\n" +
		"      - name: " + strings.Repeat("g", 130) + "\n        op: http\n        kind: get\n        url: http://127.0.0.1:1/items\n" +
		"      - end: true\n" +
		"metrics: [{scenario: " + strings.Repeat("s", 100) + ", step: " + strings.Repeat("g", 130) + "}]\n"
	if _, diags, err := compileChecksDoc(t, src); err != nil {
		t.Fatalf("fits without a window: %v %v", err, diags)
	}
	src += "thresholds: [{metric: 0, statistic: p99, comparison: lte, limit: 1s, window: 10s..20s}]\n"
	_, diags, err := compileChecksDoc(t, src)
	if err == nil || !hasDiag(diags, "PF009", "too long") {
		t.Fatalf("want too long with the window suffix, got %v %v", err, diags)
	}
}
