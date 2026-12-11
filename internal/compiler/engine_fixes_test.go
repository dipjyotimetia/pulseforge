package compiler

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/interp"
	"github.com/dipjyotimetia/pulseforge/internal/engine/scheduler"
)

func compilePlan(t *testing.T, body string) (*planv0.Plan, []Diagnostic, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "plan.yaml")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return Compile([]string{path}, Options{})
}

func wantDiag(t *testing.T, body, want string) {
	t.Helper()
	_, diags, err := compilePlan(t, body)
	for _, d := range diags {
		if strings.Contains(d.Error(), want) {
			return
		}
	}
	t.Errorf("want a diagnostic containing %q, got %v %v", want, diags, err)
}

func TestThresholdLimitRules(t *testing.T) {
	m := "metrics:\n  - {scenario: s, step: get}\nthresholds:\n"
	wantDiag(t, objBase+m+"  - {metric: 0, statistic: p95, comparison: lte}\n", "threshold requires limit")
	wantDiag(t, objBase+m+"  - {metric: 0, statistic: p95, comparison: lte, limit: 250}\n", "needs a unit")
	wantDiag(t, objBase+m+"  - {metric: 0, statistic: mean, comparison: lte, limit: 0.5}\n", "needs a unit")
	// Counts and rates stay plain numbers; latencies take durations.
	plan, diags, err := compilePlan(t, objBase+m+
		"  - {metric: 0, statistic: p95, comparison: lte, limit: 250ms}\n"+
		"  - {metric: 0, statistic: errors, comparison: lte, limit: 3}\n"+
		"  - {metric: 0, statistic: count, comparison: gte, limit: 10}\n"+
		"  - {metric: 0, statistic: error_rate, comparison: lte, limit: 0.01}\n")
	if err != nil {
		t.Fatalf("%v %v", err, diags)
	}
	if got := plan.GetThresholds()[0].GetLimit(); got != 250e6 {
		t.Fatalf("p95 limit %v", got)
	}
}

func TestPauseAndThinkRanges(t *testing.T) {
	body := "name: t\nseed: 1\nhardEnd: 5s\nallowHosts: [a.test]\nscenarios:\n" +
		"  - name: s\n    users: {count: 2, think: 1s-3s}\n    steps:\n" +
		"      - name: get\n        op: http\n        kind: get\n        url: https://a.test/\n" +
		"      - pause: 500ms-2s\n      - pause: 1s\n      - end: true\n"
	plan, diags, err := compilePlan(t, body)
	if err != nil {
		t.Fatalf("%v %v", err, diags)
	}
	vus, ok, verr := scheduler.ParseVUs(plan.GetScenarios()[0].GetWorkloadModel())
	if !ok || verr != nil || vus.Think != time.Second || vus.ThinkMax != 3*time.Second {
		t.Fatalf("users think: %q %+v %v", plan.GetScenarios()[0].GetWorkloadModel(), vus, verr)
	}
	var pauses []*planv0.Step
	for _, st := range plan.GetSteps() {
		if st.GetOpcode() == planv0.Opcode_PAUSE {
			pauses = append(pauses, st)
		}
	}
	if len(pauses) != 2 {
		t.Fatalf("%d pause steps", len(pauses))
	}
	hi, ranged := interp.PauseRangeMax(pauses[0].GetKind())
	if pauses[0].GetTimeoutNano() != int64(500*time.Millisecond) || !ranged || hi != 2*time.Second {
		t.Fatalf("ranged pause %+v", pauses[0])
	}
	if _, ranged := interp.PauseRangeMax(pauses[1].GetKind()); ranged || pauses[1].GetTimeoutNano() != int64(time.Second) {
		t.Fatalf("plain pause %+v", pauses[1])
	}
	bad := strings.Replace(body, "pause: 500ms-2s", "pause: 3s-1s", 1)
	wantDiag(t, bad, "MIN <= MAX")
}

func TestPartitionValidation(t *testing.T) {
	base := objBase + "dataSources:\n  - {location: ids.csv, format: csv, selection: %s, partition: %s}\n"
	wantDiag(t, strings.Replace(strings.Replace(base, "%s", "cycle", 1), "%s", "bogus", 1), "unknown partition")
	wantDiag(t, strings.Replace(strings.Replace(base, "%s", "unique", 1), "%s", "none", 1), "selection unique cannot use partition")
	_, diags, err := compilePlan(t, strings.Replace(strings.Replace(base, "%s", "cycle", 1), "%s", "shared", 1))
	if err != nil {
		t.Fatalf("partition shared rejected: %v %v", err, diags)
	}
}

func TestGracefulStopAndClosedWarning(t *testing.T) {
	body := strings.Replace(objBase, "    overload: Drop\n", "    overload: Drop\n    gracefulStop: 10s\n", 1)
	plan, diags, err := compilePlan(t, body)
	if err != nil {
		t.Fatalf("%v %v", err, diags)
	}
	d, ok, gerr := scheduler.GracefulStop(plan.GetScenarios()[0].GetWorkloadModel())
	if !ok || gerr != nil || d != 10*time.Second {
		t.Fatalf("gracefulStop %q: %s %v %v", plan.GetScenarios()[0].GetWorkloadModel(), d, ok, gerr)
	}
	wantDiag(t, strings.Replace(objBase, "    overload: Drop\n", "    overload: Drop\n    gracefulStop: soon\n", 1), "gracefulStop must be a duration")
	if w := Warnings(plan); len(w) != 0 {
		t.Fatalf("constant workload warned: %v", w)
	}
	closed, _, err := compilePlan(t, strings.Replace(objBase, "constant:1/s", "closed:50", 1))
	if err != nil {
		t.Fatal(err)
	}
	if w := Warnings(closed); len(w) != 1 || !strings.Contains(w[0], "burst at t=0") {
		t.Fatalf("closed:50 warnings %v", w)
	}
}
