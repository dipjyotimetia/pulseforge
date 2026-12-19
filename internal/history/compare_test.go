package history

import (
	"reflect"
	"strings"
	"testing"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

// histOf records every value once.
func histOf(t *testing.T, values ...int64) *hdr.Histogram {
	t.Helper()
	h := hdr.New(1, int64(time.Hour), 3)
	for _, v := range values {
		if err := h.RecordValue(v); err != nil {
			t.Fatal(err)
		}
	}
	return h
}

func TestComparisonExitCode(t *testing.T) {
	tests := []struct {
		name string
		c    Comparison
		want int
	}{
		{"clean", Comparison{}, 0},
		{"regression", Comparison{Regression: true}, 1},
		{"invalid", Comparison{Invalid: true}, 2},
		{"invalid wins", Comparison{Invalid: true, Regression: true}, 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.c.ExitCode(); got != tt.want {
				t.Fatalf("ExitCode() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestOptionsWithDefaults(t *testing.T) {
	tests := []struct {
		name string
		in   Options
		want Options
	}{
		{"zero", Options{}, Options{Tolerance: 0.10, MinDelta: time.Millisecond, ErrorTolerance: 0.01, ErrorRelTolerance: 1}},
		{"negative", Options{Tolerance: -1, MinDelta: -1, ErrorTolerance: -1, ErrorRelTolerance: -1}, Options{Tolerance: 0.10, MinDelta: time.Millisecond, ErrorTolerance: 0.01, ErrorRelTolerance: 1}},
		{"kept", Options{Tolerance: 0.5, MinDelta: time.Second, ErrorTolerance: 0.2, ErrorRelTolerance: 3}, Options{Tolerance: 0.5, MinDelta: time.Second, ErrorTolerance: 0.2, ErrorRelTolerance: 3}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.in.withDefaults(); got != tt.want {
				t.Fatalf("withDefaults() = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestErrorRate(t *testing.T) {
	tests := []struct {
		name   string
		c      map[string]uint64
		want   float64
		wantOK bool
	}{
		{"nil", nil, 0, false},
		{"no total", map[string]uint64{"ops.failed": 3}, 0, false},
		{"none failed", map[string]uint64{"ops.total": 10}, 0, true},
		{"quarter", map[string]uint64{"ops.total": 4, "ops.failed": 1}, 0.25, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := errorRate(tt.c)
			if got != tt.want || ok != tt.wantOK {
				t.Fatalf("errorRate() = %v, %v; want %v, %v", got, ok, tt.want, tt.wantOK)
			}
		})
	}
}

func TestLatencySeries(t *testing.T) {
	h := map[string]*hdr.Histogram{
		"b_nano": nil, "a_nano": nil, "x_nano@scn": nil, "ops.bytes": nil, "nanos": nil,
	}
	want := []string{"a_nano", "b_nano", "x_nano@scn"}
	if got := latencySeries(h); !reflect.DeepEqual(got, want) {
		t.Fatalf("latencySeries() = %v, want %v", got, want)
	}
}

func TestCompareRuns(t *testing.T) {
	ms := int64(time.Millisecond)
	tests := []struct {
		name      string
		base      func(t *testing.T) Run
		cand      func(t *testing.T) Run
		opt       Options
		wantLines []string
		wantReg   bool
		wantInv   bool
	}{
		{
			name:      "empty runs",
			base:      func(*testing.T) Run { return Run{} },
			cand:      func(*testing.T) Run { return Run{} },
			wantLines: nil,
		},
		{
			name:      "invalid runs",
			base:      func(*testing.T) Run { return Run{Report: verdict.Report{Invalid: true}} },
			cand:      func(*testing.T) Run { return Run{Report: verdict.Report{Invalid: true}} },
			wantLines: []string{"baseline run is invalid: its numbers cannot be compared", "candidate run is invalid: its numbers cannot be compared"},
			wantInv:   true,
		},
		{
			name: "latency regression past tolerance and min delta",
			base: func(t *testing.T) Run {
				return Run{Histograms: map[string]*hdr.Histogram{"http_nano": histOf(t, 10*ms)}}
			},
			cand: func(t *testing.T) Run {
				return Run{Histograms: map[string]*hdr.Histogram{"http_nano": histOf(t, 20*ms)}}
			},
			wantLines: []string{
				"http_nano p50 10.002431ms -> 20.004863ms (+100.0%)  REGRESSION",
				"http_nano p95 10.002431ms -> 20.004863ms (+100.0%)  REGRESSION",
				"http_nano p99 10.002431ms -> 20.004863ms (+100.0%)  REGRESSION",
			},
			wantReg: true,
		},
		{
			name: "latency change under min delta is not a regression",
			base: func(t *testing.T) Run {
				return Run{Histograms: map[string]*hdr.Histogram{"http_nano": histOf(t, 100)}}
			},
			cand: func(t *testing.T) Run {
				return Run{Histograms: map[string]*hdr.Histogram{"http_nano": histOf(t, 200)}}
			},
			wantLines: []string{
				"http_nano p50 100ns -> 200ns (+100.0%)",
				"http_nano p95 100ns -> 200ns (+100.0%)",
				"http_nano p99 100ns -> 200ns (+100.0%)",
			},
		},
		{
			name: "scheduler lag never regresses",
			base: func(t *testing.T) Run {
				return Run{Histograms: map[string]*hdr.Histogram{"scheduler_lag_nano": histOf(t, 10*ms), "other_nano": histOf(t, ms)}}
			},
			cand: func(t *testing.T) Run {
				return Run{Histograms: map[string]*hdr.Histogram{"other_nano": histOf(t)}}
			},
			wantLines: []string{
				"other_nano: no samples in the candidate  REGRESSION",
				"scheduler_lag_nano: no samples in the candidate",
			},
			wantReg: true,
		},
		{
			name: "empty baseline series is skipped",
			base: func(t *testing.T) Run {
				return Run{Histograms: map[string]*hdr.Histogram{"a_nano": histOf(t), "b_nano": nil}}
			},
			cand:      func(*testing.T) Run { return Run{} },
			wantLines: nil,
		},
		{
			name: "error rate and throughput",
			base: func(*testing.T) Run {
				return Run{Counters: map[string]uint64{"ops.total": 100, "ops.failed": 1}, Duration: 10 * time.Second}
			},
			cand: func(*testing.T) Run {
				return Run{Counters: map[string]uint64{"ops.total": 50, "ops.failed": 5}, Duration: 10 * time.Second}
			},
			wantLines: []string{
				"error rate 1.00% -> 10.00%  REGRESSION",
				"throughput 10.0/s -> 5.0/s (-50.0%)  REGRESSION",
			},
			wantReg: true,
		},
		{
			name: "within tolerances",
			base: func(*testing.T) Run {
				return Run{Counters: map[string]uint64{"ops.total": 100}, Duration: 10 * time.Second}
			},
			cand: func(*testing.T) Run {
				return Run{Counters: map[string]uint64{"ops.total": 95}, Duration: 10 * time.Second}
			},
			wantLines: []string{
				"error rate 0.00% -> 0.00%",
				"throughput 10.0/s -> 9.5/s (-5.0%)",
			},
		},
		{
			name: "objective that now fails",
			base: func(*testing.T) Run {
				return Run{Report: verdict.Report{Objectives: []evidencev0.ObjectiveRecord{
					{MetricKey: "http_nano", Statistic: "p99", Passed: true},
					{MetricKey: "grpc_nano", Statistic: "p95", Passed: false},
				}}}
			},
			cand: func(*testing.T) Run {
				return Run{Report: verdict.Report{Objectives: []evidencev0.ObjectiveRecord{
					{MetricKey: "http_nano", Statistic: "p99", Passed: false, Observed: 2, Limit: 1},
					{MetricKey: "grpc_nano", Statistic: "p95", Passed: false},
					{MetricKey: "new_nano", Statistic: "p50", Passed: false},
				}}}
			},
			wantLines: []string{"objective http_nano p99 now fails (observed 2, limit 1)  REGRESSION"},
			wantReg:   true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := CompareRuns(tt.base(t), tt.cand(t), tt.opt)
			if !reflect.DeepEqual(got.Lines, tt.wantLines) {
				t.Errorf("Lines =\n%q\nwant\n%q", got.Lines, tt.wantLines)
			}
			if got.Regression != tt.wantReg || got.Invalid != tt.wantInv {
				t.Errorf("Regression, Invalid = %v, %v; want %v, %v", got.Regression, got.Invalid, tt.wantReg, tt.wantInv)
			}
		})
	}
}

func TestZeroBaselineAndQueueWait(t *testing.T) {
	for _, key := range []string{"s.get.latency_nano", "queue_wait_nano"} {
		base := Run{Histograms: map[string]*hdr.Histogram{key: histOf(t, 0)}}
		cand := Run{Histograms: map[string]*hdr.Histogram{key: histOf(t, int64(100*time.Millisecond))}}
		got := CompareRuns(base, cand, Options{})
		if got.Regression != (key != "queue_wait_nano") {
			t.Fatalf("%s: %+v", key, got)
		}
	}
}

// The error rate also has a relative tolerance: 0.01% -> 0.9% is a
// regression although it is inside the one-point absolute tolerance, and
// a step's error rate is judged on its own; a couple of stray errors are
// not a regression.
func TestErrorRateRelativeAndPerStep(t *testing.T) {
	run := func(total, failed uint64) Run {
		return Run{Counters: map[string]uint64{"ops.total": total, "ops.failed": failed,
			"s.pay.latency_nano.total": total, "s.pay.latency_nano.errors": failed}}
	}
	if c := CompareRuns(run(100_000, 10), run(100_000, 900), Options{}); !c.Regression {
		t.Fatalf("0.01%% -> 0.9%% not a regression: %q", c.Lines)
	}
	if c := CompareRuns(run(100_000, 10), run(100_000, 15), Options{}); c.Regression {
		t.Fatalf("0.01%% -> 0.015%% is noise: %q", c.Lines)
	}
	if c := CompareRuns(run(1000, 0), run(1000, 2), Options{}); c.Regression {
		t.Fatalf("2 stray errors are not a regression: %q", c.Lines)
	}
	// One step regressed while the run-wide rate is diluted by another.
	b, cand := run(100_000, 0), run(100_000, 0)
	b.Counters["s.get.latency_nano.total"], b.Counters["s.get.latency_nano.errors"] = 1000, 1
	cand.Counters["s.get.latency_nano.total"], cand.Counters["s.get.latency_nano.errors"] = 1000, 50
	cand.Counters["ops.failed"] = 50
	b.Counters["ops.failed"] = 1
	// A second measure of the same step counts the same ops: one line.
	b.Counters["s.get.ttfb_nano.total"], b.Counters["s.get.ttfb_nano.errors"] = 1000, 1
	cand.Counters["s.get.ttfb_nano.total"], cand.Counters["s.get.ttfb_nano.errors"] = 1000, 50
	c := CompareRuns(b, cand, Options{})
	found := 0
	for _, l := range c.Lines {
		if strings.HasPrefix(l, "s.get error rate") && strings.Contains(l, "REGRESSION") {
			found++
		}
	}
	if found != 1 {
		t.Fatalf("step error rate 0.1%% -> 5%%: %d lines flagged, want 1: %q", found, c.Lines)
	}
}

// A bundle from before send windows has only its collection window (with
// the graceful drain): both runs are then compared over collection
// windows, not one over each kind.
func TestThroughputComparesLikeWindows(t *testing.T) {
	b := Run{Counters: map[string]uint64{"ops.total": 1000}, Duration: 12 * time.Second}
	cand := Run{Counters: map[string]uint64{"ops.total": 1000}, Duration: 10 * time.Second, SendWindow: true, Collection: 12 * time.Second}
	c := CompareRuns(b, cand, Options{})
	found := false
	for _, l := range c.Lines {
		if strings.HasPrefix(l, "throughput") {
			found = true
			if !strings.Contains(l, "+0.0%") || !strings.Contains(l, "collection windows") {
				t.Fatalf("mixed windows: %q", l)
			}
		}
	}
	if !found {
		t.Fatalf("no throughput line: %q", c.Lines)
	}
}
