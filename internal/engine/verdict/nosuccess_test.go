package verdict

import (
	"testing"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
)

// A latency objective on a step whose every request failed fast (a closed
// port, onError: continue) used to pass on the failures' 0.4 ms timings.
// With no successful request it fails; with some, it reads every sample
// as before (k6 and Locust semantics).
func TestLatencyObjectiveNeedsSuccesses(t *testing.T) {
	const key = "s.get.latency_nano"
	plan := &planv0.Plan{
		Metrics:    []*planv0.MetricDef{{Scenario: "s", Step: "get", Measure: "latency_nano"}},
		Thresholds: []*planv0.Threshold{{MetricId: 0, Statistic: "p95", Comparison: "lt", Limit: 50e6}},
	}
	h := queueWaitHist(t, 100, 400_000)
	in := Input{Plan: plan, Histograms: map[string]*hdr.Histogram{key: h},
		Counters: map[string]uint64{key: 100, key + ".total": 100, key + ".errors": 100}}
	r := Evaluate(in)
	if r.ExitCode != 1 || r.Objectives[0].Passed {
		t.Fatalf("every request failed: exit %d passed %v, want 1 and failed", r.ExitCode, r.Objectives[0].Passed)
	}
	if r.Objectives[0].Observed == 0 {
		t.Fatal("the observed p95 is still reported")
	}
	in.Counters[key+".errors"] = 99
	if r := Evaluate(in); r.ExitCode != 0 {
		t.Fatalf("one success: exit %d, want 0 (the series is judged as before)", r.ExitCode)
	}
	if NoSuccesses("error_rate", key, in.Counters) || NoSuccesses("count", key, in.Counters) {
		t.Fatal("only latency statistics need successes")
	}
}
