package controller

import (
	"math"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
)

// workerWithTail scheduled n arrivals, handed over is of them at lag and
// the rest at 100 µs, and missed missed.
func workerWithTail(t *testing.T, n, late uint64, lag time.Duration, missed uint64) storedEvidence {
	t.Helper()
	h := iev.NewLatencyHistogram()
	for i := range n {
		v := int64(100 * time.Microsecond)
		if i < late {
			v = int64(lag)
		}
		_ = h.RecordValue(v)
	}
	raw, err := iev.Compress(h)
	if err != nil {
		t.Fatal(err)
	}
	return storedEvidence{
		counters:   map[string]uint64{"scheduled": n, "started": n - missed, "ops.total": n - missed, "missed": missed},
		histograms: map[string][]byte{"scheduler_lag_nano": raw},
	}
}

// 500 identical healthy workers, 600 arrivals each, about 0.5% of
// hand-overs at 3 ms (the fleet's p99 is 100 µs, under the 2 ms gate) and
// an occasional single miss: chance alone puts some workers
// over 1% late or over 0.1% missed on their own small sample. None of
// them is an outlier, and the fleet is valid (H2).
func TestFleetHealthyWorkersAreNotOutliers(t *testing.T) {
	var bs []storedEvidence
	for i := range 500 {
		// Spread the 0.5% unevenly, as chance does: most workers have
		// 3 late of 600, some 7 or 8 (over 1% on their own), and every
		// tenth missed one arrival (over 0.1% of 600).
		late := uint64(3)
		if i%25 == 0 {
			late = 8
		} else if i%7 == 0 {
			late = 7
		}
		var missed uint64
		if i%10 == 0 {
			missed = 1
		}
		bs = append(bs, workerWithTail(t, 600, late, 3*time.Millisecond, missed))
	}
	in := fleetInput(bs...)
	in.plan = testPlan("demo", int64(time.Minute), 500)
	run, err := mergeFleet(in)
	if err != nil {
		t.Fatal(err)
	}
	for i := range run.report.Validity {
		if rec := &run.report.Validity[i]; !rec.Passed {
			t.Fatalf("healthy fleet judged invalid by %s observed=%v limit=%v", rec.Signal, rec.Observed, rec.Limit)
		}
	}
	if run.report.ExitCode == 2 {
		t.Fatalf("healthy fleet exit 2: %v", run.report.Validity)
	}

	// One worker of them saturated (p99 lag 50 ms on a fifth of its
	// arrivals) is still named, even on its small sample.
	bs[123] = workerWithTail(t, 600, 120, 50*time.Millisecond, 0)
	// And one that missed 5% of its arrivals.
	bs[321] = workerWithTail(t, 600, 3, 3*time.Millisecond, 30)
	in = fleetInput(bs...)
	in.plan = testPlan("demo", int64(time.Minute), 500)
	run, err = mergeFleet(in)
	if err != nil {
		t.Fatal(err)
	}
	if run.report.ExitCode != 2 || !hasFailed(run.report.Validity, "worker:w123:p99_scheduler_lag") ||
		!hasFailed(run.report.Validity, "worker:w321:missed_arrival_rate") {
		t.Fatalf("exit %d validity %v: want w123 lag and w321 missed named", run.report.ExitCode, run.report.Validity)
	}
	for i := range run.report.Validity {
		if rec := &run.report.Validity[i]; !rec.Passed && rec.Signal != "worker:w123:p99_scheduler_lag" && rec.Signal != "worker:w321:missed_arrival_rate" {
			t.Fatalf("healthy worker named: %s", rec.Signal)
		}
	}
}

// Resource faults are not a sample: one on any worker of a large fleet
// still makes it invalid.
func TestFleetResourceFaultIsNotStatistical(t *testing.T) {
	var bs []storedEvidence
	for range 200 {
		bs = append(bs, workerWithTail(t, 600, 0, 0, 0))
	}
	bs[77].counters["ops.failed.generator_fault"] = 1
	bs[77].counters["ops.failed"] = 1
	run, err := mergeFleet(fleetInput(bs...))
	if err != nil {
		t.Fatal(err)
	}
	if run.report.ExitCode != 2 || !hasFailed(run.report.Validity, "worker:w77:"+verdict.GeneratorResourceFaults) {
		t.Fatalf("exit %d validity %v", run.report.ExitCode, run.report.Validity)
	}
}

func TestBinomialTail(t *testing.T) {
	for _, tc := range []struct {
		k, n uint64
		p    float64
		want float64
	}{
		{0, 10, 0.5, 1},
		{10, 10, 0.5, math.Pow(0.5, 10)},
		{9, 10, 0.5, 11 * math.Pow(0.5, 10)},
		{1, 600, 0.001, 1 - math.Pow(0.999, 600)},
		{2, 3, 0.1, 3*0.01*0.9 + 0.001},
	} {
		got := binomialTail(tc.k, tc.n, tc.p)
		if tc.want != 1 && math.Abs(got-tc.want)/tc.want > 1e-9 {
			t.Errorf("P(X>=%d | %d, %v) = %v, want %v", tc.k, tc.n, tc.p, got, tc.want)
		}
		if tc.want == 1 && got != 1 {
			t.Errorf("P(X>=%d | %d, %v) = %v, want 1", tc.k, tc.n, tc.p, got)
		}
	}
	// Millions of samples neither overflow nor underflow to NaN.
	if got := binomialTail(20_000, 1_000_000, 0.01); got < 0 || got > 1e-100 || math.IsNaN(got) {
		t.Errorf("2%% of 1e6 at 1%%: %v", got)
	}
}
