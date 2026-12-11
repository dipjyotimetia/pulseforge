package compiler

import (
	"testing"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
)

func TestGeneratedStepName(t *testing.T) {
	for _, tc := range []struct {
		line int
		kind string
		want string
	}{
		{31, "post", "L31_post"},
		{7, "", "L7"},
		{12, "Produce.Raw", "L12_produce_raw"},
	} {
		if got := generatedStepName(tc.line, tc.kind); got != tc.want {
			t.Errorf("generatedStepName(%d, %q) = %q, want %q", tc.line, tc.kind, got, tc.want)
		}
	}
}

func TestEveryOpStepIsMeasured(t *testing.T) {
	src := `name: m
seed: 1
hardEnd: 10s
allowHosts: ["127.0.0.1"]
scenarios:
  - name: browse
    workload: constant:1/s
    steps:
      - name: home
        op: http
        kind: get
        url: "http://127.0.0.1:1/"
      - op: http
        kind: post
        url: "http://127.0.0.1:1/x"
      - end: true
metrics:
  - {scenario: browse, step: home, measure: ttfb_nano}
thresholds:
  - {metric: 0, statistic: p99, comparison: lte, limit: 1s}
`
	plan, diags, err := compileChecksDoc(t, src)
	if err != nil || plan == nil {
		t.Fatalf("compile: %v %v", err, diags)
	}
	got := map[string]string{}
	for _, m := range plan.GetMetrics() {
		got[m.GetScenario()+"/"+m.GetStep()] += m.GetMeasure() + ";"
	}
	if plan.GetMetrics()[0].GetMeasure() != "ttfb_nano" {
		t.Fatalf("declared metric moved: %v", plan.GetMetrics())
	}
	if got["browse/home"] != "ttfb_nano;" {
		t.Errorf("home keeps its declared metric only, got %q", got["browse/home"])
	}
	if got["browse/L13_post"] != "latency_nano;" {
		t.Errorf("unnamed op not measured: %v", got)
	}
	for _, st := range plan.GetSteps() {
		if st.GetOpcode() == planv0.Opcode_OP && st.GetMetricId() == 0 {
			t.Errorf("op step %v has no metric", st)
		}
	}
}
