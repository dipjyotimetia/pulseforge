package compiler

import "testing"

// Two different steps must not share an evidence series. The engine keys
// every step's measurements as "<scenario>.<step>.<measure>"
// (run.metricKey, verdict.metricKey), so scenario "api.v2" step "list.v1"
// and scenario "api" step "v2.list.v1" both write
// "api.v2.list.v1.latency_nano". End to end against the mock server
// (deploy/demo mock-server, 4s run, both steps at 5/s): Prometheus showed
// the two steps apart (api.v2/list.v1: 20 requests, 20 x 200; api/v2.list.v1:
// 20 requests, 18 x 404 + 2 x 500), while summary.json and the text/HTML
// report merged them into one row "api.v2 / list.v1: 40 requests, 50%
// errors", with one latency histogram for both endpoints. A threshold on
// either step would read the merged series.
//
// The compiler refuses such a plan.
func TestMetricKeysDoNotCollide(t *testing.T) {
	src := `name: collide
seed: 1
hardEnd: 4s
allowHosts: ["127.0.0.1"]
scenarios:
  - name: api.v2
    workload: constant:5/s
    steps:
      - name: list.v1
        op: http
        kind: get
        url: "http://127.0.0.1:1/ok"
      - end: true
  - name: api
    workload: constant:5/s
    steps:
      - name: v2.list.v1
        op: http
        kind: get
        url: "http://127.0.0.1:1/missing"
      - end: true
`
	plan, diags, err := compileChecksDoc(t, src)
	if err != nil || plan == nil {
		if !hasDiag(diags, "PF009", "share the evidence series") {
			t.Fatalf("refused without the shared-series diagnostic: %v %v", err, diags)
		}
		return
	}
	owner := map[string]string{}
	for _, m := range plan.GetMetrics() {
		key := m.GetScenario() + "." + m.GetStep() + "." + m.GetMeasure()
		who := m.GetScenario() + " / " + m.GetStep()
		if prev, ok := owner[key]; ok && prev != who {
			t.Errorf("steps %q and %q share the evidence series %q: their counts, errors and latency are merged in summary.json, the report and thresholds", prev, who, key)
		}
		owner[key] = who
	}
}

// Dots alone are allowed: only coinciding series are refused.
func TestDottedNamesWithDistinctSeriesCompile(t *testing.T) {
	src := `name: dots
scenarios:
  - name: api.v2
    workload: constant:5/s
    steps:
      - name: list.v1
        op: http
        kind: get
        url: "http://127.0.0.1:1/ok"
      - end: true
`
	if _, diags, err := compileChecksDoc(t, src); err != nil {
		t.Fatalf("%v %v", err, diags)
	}
}
