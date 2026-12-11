package compiler

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func compileDoc(t *testing.T, body string) ([]Diagnostic, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "plan.yaml")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	_, diags, err := Compile([]string{path}, Options{})
	return diags, err
}

const objBase = "name: t\nseed: 1\nhardEnd: 5s\nallowHosts: [a.test]\nscenarios:\n  - name: s\n    workload: constant:1/s\n    overload: Drop\n    steps:\n" +
	"      - name: get\n        op: http\n        kind: get\n        url: https://a.test/\n      - end: true\n"

func TestThresholdValidation(t *testing.T) {
	cases := []struct {
		tail, want string
	}{
		{"metrics:\n  - {scenario: s, step: get}\nthresholds:\n  - {metric: 0, statistic: p97, comparison: lte, limit: 1}\n", "unknown statistic"},
		{"metrics:\n  - {scenario: s, step: get}\nthresholds:\n  - {metric: 0, statistic: p95, comparison: \"less than\", limit: 1}\n", "unknown comparison"},
		{"metrics:\n  - {scenario: s, step: get}\nthresholds:\n  - {metric: 0, statistic: p95, comparison: lte, limit: 1, window: steady}\n", "FROM.."},
		{"metrics:\n  - {scenario: s, step: gett}\nthresholds:\n  - {metric: 0, statistic: p95, comparison: lte, limit: 1}\n", "names no step"},
		{"metrics:\n  - {scenario: s, step: get, measure: error_rate}\n", "unknown measure"},
		{"metrics:\n  - {scenario: s, step: get}\nthresholds:\n  - {metric: 0, statistic: p95, comparison: lte, limit: fast}\n", "duration"},
	}
	for _, tc := range cases {
		diags, err := compileDoc(t, objBase+tc.tail)
		found := false
		for _, d := range diags {
			found = found || strings.Contains(d.Error(), tc.want)
		}
		if !found {
			t.Errorf("%q: want a diagnostic containing %q, got %v %v", tc.tail, tc.want, diags, err)
		}
	}
}

func TestThresholdLimitsAndWindows(t *testing.T) {
	path := filepath.Join(t.TempDir(), "plan.yaml")
	body := objBase + "metrics:\n  - {scenario: s, step: get, measure: ttfb_nano}\nthresholds:\n" +
		"  - {metric: 0, statistic: p95, comparison: lte, limit: 250ms, window: \"10s..\"}\n" +
		"  - {metric: 0, statistic: error_rate, comparison: lt, limit: 1%}\n"
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, diags, err := Compile([]string{path}, Options{})
	if err != nil || len(diags) != 0 {
		t.Fatalf("%v %v", err, diags)
	}
	th := plan.GetThresholds()
	if th[0].GetLimit() != 250e6 || th[0].GetWindow() != "10s.." || th[1].GetLimit() != 0.01 {
		t.Fatalf("thresholds %v", th)
	}
}

func TestMethodConflictsWithKind(t *testing.T) {
	base := "name: m\nseed: 1\nhardEnd: 2s\nallowHosts: [example.test]\nscenarios:\n  - name: s\n    workload: closed:1\n    overload: Drop\n    steps:\n      - name: call\n        op: http\n        kind: %s\n        method: %s\n        url: https://example.test/\n      - end: true\n"
	for _, c := range []struct {
		kind, method string
		bad          bool
	}{{"get", "POST", true}, {"request", "POST", false}, {"post", "post", false}} {
		diags, _ := compileDoc(t, fmt.Sprintf(base, c.kind, c.method))
		got := false
		for _, d := range diags {
			got = got || strings.Contains(d.Error(), "conflicts with kind")
		}
		if got != c.bad {
			t.Errorf("kind %s method %s: PF009=%v, want %v (%v)", c.kind, c.method, got, c.bad, diags)
		}
	}
}

func TestSecretReferences(t *testing.T) {
	base := "name: s\nseed: 1\nhardEnd: 2s\nallowHosts: [example.test]\n%sscenarios:\n  - name: s\n    workload: closed:1\n    overload: Drop\n    steps:\n      - name: call\n        op: http\n        kind: get\n        url: https://example.test/\n        headers:\n          Authorization: \"Bearer {{secret.TOKEN}}\"\n      - end: true\n"
	diags, _ := compileDoc(t, fmt.Sprintf(base, ""))
	found := false
	for _, d := range diags {
		found = found || strings.Contains(d.Error(), "not declared")
	}
	if !found {
		t.Fatalf("undeclared secret compiled: %v", diags)
	}
	if diags, err := compileDoc(t, fmt.Sprintf(base, "secrets: [\"secret://env/TOKEN\"]\n")); err != nil || len(diags) != 0 {
		t.Fatalf("declared secret: %v %v", diags, err)
	}
	diags, _ = compileDoc(t, fmt.Sprintf(base, "secrets: [\"secret://vault/TOKEN\"]\n"))
	if len(diags) == 0 {
		t.Fatal("unknown provider accepted")
	}
}
