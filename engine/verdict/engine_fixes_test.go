package verdict

import (
	"testing"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
)

func lagHist(t *testing.T, vals ...int64) *hdr.Histogram {
	t.Helper()
	h := iev.NewLatencyHistogram()
	for _, v := range vals {
		if err := h.RecordValue(v); err != nil {
			t.Fatal(err)
		}
	}
	return h
}

// The lag gate reports the same p99 a summary shows; at low sample counts
// one outlier is allowed, two are not, and from MinLagSamples on the p99
// itself is judged.
func TestLagGateReportsTrueP99(t *testing.T) {
	gate := map[string]Gate{"p99_scheduler_lag": {Comparison: "lte", Limit: 2_000_000}}
	vals := make([]int64, 29)
	for i := range vals {
		vals[i] = 50_000
	}
	h := lagHist(t, append(vals, 2_360_000)...)
	rep := Evaluate(Input{Histograms: map[string]*hdr.Histogram{"scheduler_lag_nano": h}, Gates: gate})
	v := &rep.Validity[0]
	if v.Observed != float64(h.ValueAtPercentile(99)) {
		t.Fatalf("observed %v, summary p99 %d", v.Observed, h.ValueAtPercentile(99))
	}
	if !v.Passed || rep.ExitCode != 0 {
		t.Fatalf("one 2.36ms outlier in 30 samples failed the gate: %+v", v)
	}
	h = lagHist(t, append(vals[:28], 2_360_000, 2_360_000)...)
	if rep := Evaluate(Input{Histograms: map[string]*hdr.Histogram{"scheduler_lag_nano": h}, Gates: gate}); rep.ExitCode != 2 {
		t.Fatalf("two outliers in 30 passed: %+v", rep.Validity)
	}
	many := make([]int64, 200)
	for i := range many {
		many[i] = 50_000
	}
	many[0], many[1], many[2] = 3_000_000, 3_000_000, 3_000_000
	h = lagHist(t, many...)
	if rep := Evaluate(Input{Histograms: map[string]*hdr.Histogram{"scheduler_lag_nano": h}, Gates: gate}); rep.ExitCode != 2 {
		t.Fatalf("p99 over the limit with 200 samples passed: %+v", rep.Validity)
	}
	many[2] = 50_000
	h = lagHist(t, many...)
	if rep := Evaluate(Input{Histograms: map[string]*hdr.Histogram{"scheduler_lag_nano": h}, Gates: gate}); rep.ExitCode != 0 {
		t.Fatalf("p99 under the limit with 200 samples failed: %+v", rep.Validity)
	}
}

func TestInterruptedJourneyGate(t *testing.T) {
	for _, tc := range []struct {
		c    map[string]uint64
		exit int
	}{
		{map[string]uint64{"scheduled": 15, "started": 15, "interrupted": 15}, 2},
		{map[string]uint64{"scheduled": 1000, "started": 1000, "completed": 999, "interrupted": 1}, 0},
		{map[string]uint64{"scheduled": 20, "started": 20, "completed": 19, "interrupted": 1}, 0}, // one at the edge
		{map[string]uint64{"scheduled": 100, "started": 100, "completed": 90, "interrupted": 10}, 2},
		{map[string]uint64{"scheduled": 100, "completed": 90, "interrupted": 10}, 2}, // no "started": derived
	} {
		rep := Evaluate(Input{Counters: tc.c, Gates: DefaultGates()})
		if rep.ExitCode != tc.exit {
			t.Fatalf("%v: exit %d, want %d (%+v)", tc.c, rep.ExitCode, tc.exit, rep.Validity)
		}
	}
	if !KnownSignal("interrupted_journey_rate") {
		t.Fatal("interrupted_journey_rate is not a known signal")
	}
}

// errors on a step that ran nothing fails, like every other statistic.
func TestErrorsThresholdOnZeroOpsFails(t *testing.T) {
	plan := &planv0.Plan{
		Metrics:    []*planv0.MetricDef{{Scenario: "s", Step: "get", Measure: "latency_nano"}},
		Thresholds: []*planv0.Threshold{{MetricId: 0, Statistic: "errors", Comparison: "lte", Limit: 0}},
	}
	rep := Evaluate(Input{Plan: plan, Counters: map[string]uint64{}})
	if rep.ExitCode != 1 || rep.Objectives[0].Passed {
		t.Fatalf("errors lte 0 on zero ops: exit %d %+v", rep.ExitCode, rep.Objectives)
	}
	rep = Evaluate(Input{Plan: plan, Counters: map[string]uint64{"s.get.latency_nano.total": 10}})
	if rep.ExitCode != 0 {
		t.Fatalf("errors lte 0 with 10 clean ops: exit %d", rep.ExitCode)
	}
}
