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
	// Mid-run (abortOnFail), a series whose first requests failed is
	// not yet "every request failed": the rule waits for the end.
	in.Partial = true
	if r := Evaluate(in); r.ExitCode != 0 || !r.Objectives[0].Passed {
		t.Fatalf("partial counters: exit %d, want 0 (no-successes rule is final-only)", r.ExitCode)
	}
	in.Partial = false
	in.Counters[key+".errors"] = 99
	if r := Evaluate(in); r.ExitCode != 0 {
		t.Fatalf("one success: exit %d, want 0 (the series is judged as before)", r.ExitCode)
	}
	if NoSuccesses("error_rate", key, in.Counters) || NoSuccesses("count", key, in.Counters) {
		t.Fatal("only latency statistics need successes")
	}
}

// count is every operation of the step (.total), not only those with a
// latency sample: an op that failed before it could be timed still ran.
func TestCountReadsTotal(t *testing.T) {
	const key = "s.get.latency_nano"
	plan := &planv0.Plan{
		Metrics:    []*planv0.MetricDef{{Scenario: "s", Step: "get", Measure: "latency_nano"}},
		Thresholds: []*planv0.Threshold{{MetricId: 0, Statistic: "count", Comparison: "gte", Limit: 10}},
	}
	r := Evaluate(Input{Plan: plan, Counters: map[string]uint64{key: 6, key + ".total": 10, key + ".errors": 4}})
	if r.ExitCode != 0 || r.Objectives[0].Observed != 10 {
		t.Fatalf("count observed %v exit %d, want 10 and 0", r.Objectives[0].Observed, r.ExitCode)
	}
	// An older bundle without .total reads the series counter.
	r = Evaluate(Input{Plan: plan, Counters: map[string]uint64{key: 10}})
	if r.Objectives[0].Observed != 10 {
		t.Fatalf("legacy count %v", r.Objectives[0].Observed)
	}
}
