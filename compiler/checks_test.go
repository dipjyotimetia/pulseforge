package compiler

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
)

func compileChecksDoc(t *testing.T, doc string) (*planv0.Plan, []Diagnostic, error) {
	t.Helper()
	p := filepath.Join(t.TempDir(), "s.yaml")
	if err := os.WriteFile(p, []byte(doc), 0o644); err != nil {
		t.Fatal(err)
	}
	return Compile([]string{p}, Options{})
}

const checksHead = "name: c\nhardEnd: 1s\nscenarios:\n  - name: s\n    workload: constant:1/s\n    slots: 1\n    steps:\n" +
	"      - name: get\n        op: http\n        kind: get\n        url: http://h/\n" +
	"        checks: ['slot0 == \"\"', {name: named, expr: 'slot0 != \"x\"'}]\n" +
	"      - name: solo\n        check: 'true'\n" +
	"      - name: hard\n        assert: 'true'\n" +
	"      - end: true\n"

func TestChecksLowerToSoftAsserts(t *testing.T) {
	plan, diags, err := compileChecksDoc(t, checksHead+
		"thresholds:\n  - {metric: checks, statistic: rate, comparison: gte, limit: 99%}\n"+
		"  - {metric: checks.named, statistic: rate, comparison: gte, limit: 0.5}\n")
	if err != nil {
		t.Fatal(err, diags)
	}
	var kinds []string
	for _, st := range plan.Steps {
		if st.Opcode == planv0.Opcode_ASSERT {
			kinds = append(kinds, st.Kind)
		}
	}
	want := []string{`check:slot0 == ""`, "check:named", "check:solo", "assert:hard"}
	if strings.Join(kinds, "|") != strings.Join(want, "|") {
		t.Fatalf("assert kinds %q, want %q", kinds, want)
	}
	// The two check metrics come first; the op step's own latency metric,
	// added for every op step, comes after them.
	if len(plan.Metrics) != 3 || plan.Metrics[2].Step != "get" || plan.Metrics[2].Measure != "latency_nano" || plan.Metrics[0].Measure != "checks" || plan.Metrics[0].Step != "" || plan.Metrics[1].Step != "named" {
		t.Fatalf("metrics %v", plan.Metrics)
	}
	if plan.Thresholds[0].MetricId != 0 || plan.Thresholds[1].MetricId != 1 || plan.Thresholds[0].Limit != 0.99 {
		t.Fatalf("thresholds %v", plan.Thresholds)
	}
}

func TestChecksThresholdMisuseRefused(t *testing.T) {
	for _, tc := range []struct{ th, want string }{
		{"{metric: checks.nope, statistic: rate, comparison: gte, limit: 1}", `no check is named "nope"`},
		{"{metric: checks, statistic: p99, comparison: lte, limit: 1}", "does not apply to checks"},
		{"{metric: other, statistic: rate, comparison: gte, limit: 1}", "metric must be an integer"},
	} {
		_, diags, err := compileChecksDoc(t, checksHead+"thresholds:\n  - "+tc.th+"\n")
		if err == nil || len(diags) == 0 || !strings.Contains(diags[0].Message, tc.want) {
			t.Errorf("%s: got %v %v, want %q", tc.th, err, diags, tc.want)
		}
	}
	doc := checksHead + "metrics:\n  - {scenario: s, step: get}\nthresholds:\n  - {metric: 0, statistic: rate, comparison: gte, limit: 1}\n"
	if _, diags, err := compileChecksDoc(t, doc); err == nil || !strings.Contains(diags[0].Message, "rate applies only") {
		t.Errorf("rate on a latency metric: %v %v", err, diags)
	}
}

// A bad users.think is reported in the author's words, not as the internal
// workload token.
func TestBadThinkShowsAuthorText(t *testing.T) {
	doc := "name: c\nhardEnd: 1s\nscenarios:\n  - name: s\n    users: {count: 2, think: soon}\n    steps:\n      - end: true\n"
	_, diags, err := compileChecksDoc(t, doc)
	if err == nil || len(diags) != 1 {
		t.Fatalf("want one diagnostic, got %v %v", err, diags)
	}
	msg := diags[0].Message
	if !strings.Contains(msg, `think "soon"`) || strings.Contains(msg, "vus:") || diags[0].Field != "scenarios[0].users.think" {
		t.Fatalf("diagnostic %+v", diags[0])
	}
}
