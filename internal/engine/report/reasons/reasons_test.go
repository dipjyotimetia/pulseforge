package reasons

import (
	"strings"
	"testing"

	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
)

func TestCompute(t *testing.T) {
	lag := func() evidencev0.ValidityRecord {
		return evidencev0.ValidityRecord{Signal: "p99_scheduler_lag", Observed: 3_244_031, Limit: 2_000_000, Comparison: "lte"}
	}
	okSignal := func() evidencev0.ValidityRecord {
		return evidencev0.ValidityRecord{Signal: "missed_arrival_rate", Observed: 0, Limit: 0.001, Comparison: "lte", Passed: true}
	}
	p95 := func() evidencev0.ObjectiveRecord {
		return evidencev0.ObjectiveRecord{MetricKey: "browse.home.latency_nano", Statistic: "p95", Observed: 78_700_000, Limit: 50_000_000, Comparison: "lte"}
	}
	journeys := map[string]uint64{
		"journeys.browse.completed": 8157, "journeys.browse.failed": 415,
		"journey.failed.op_failed": 415, "journey.failed.op_failed@pay (demo.yaml:31)": 300, "journey.failed.op_failed@cart": 115,
	}
	tests := []struct {
		name  string
		in    Input
		kinds []string
		sev   []Severity
		text  []string
	}{
		{name: "pass", in: Input{Validity: []evidencev0.ValidityRecord{okSignal()}}},
		{
			// The case that motivated this: every threshold passed, the
			// run failed on journeys, and the report must say so.
			name: "journeys only", in: Input{ExitCode: 1, Counters: journeys},
			kinds: []string{KindJourneys}, sev: []Severity{Fail},
			text: []string{"415 journeys failed (4.84% of 8,572); most often op_failed at pay (demo.yaml:31) (300)."},
		},
		{
			name: "objective then journeys", in: Input{ExitCode: 1, Objectives: []evidencev0.ObjectiveRecord{p95()}, Counters: journeys},
			kinds: []string{KindObjective, KindJourneys}, sev: []Severity{Fail, Fail},
			text: []string{"browse / home p95 was 78.7 ms, limit ≤ 50 ms."},
		},
		{
			name: "invalid first", in: Input{ExitCode: 2, Validity: []evidencev0.ValidityRecord{okSignal(), lag()}, Objectives: []evidencev0.ObjectiveRecord{p95()}},
			kinds: []string{KindValidity, KindObjective}, sev: []Severity{Invalid, Fail},
			text: []string{"Scheduler lag p99 was 3.24 ms, limit ≤ 2 ms"},
		},
		{
			name: "warnings on a pass", in: Input{Counters: map[string]uint64{"journeys.a.completed": 10, "journeys.a.interrupted": 2, "journeys.a.failed": 1}, Failovers: 1},
			kinds: []string{KindJourneys, KindInterrupted, KindFailover}, sev: []Severity{Warn, Warn, Warn},
			text: []string{"1 journey failed", "2 journeys were cut off", "1 worker failed over"},
		},
		{
			name: "missing worker", in: Input{ExitCode: 2, MissingWorkers: []string{"w-3"}},
			kinds: []string{KindWorker}, sev: []Severity{Invalid}, text: []string{"Worker w-3 uploaded no evidence"},
		},
		{
			name: "tool error", in: Input{ExitCode: 3},
			kinds: []string{KindToolError}, sev: []Severity{Error},
		},
		{
			name: "unexplained exit", in: Input{ExitCode: 1},
			kinds: []string{KindUnexplained}, sev: []Severity{Fail},
		},
		{
			name: "run totals win", in: Input{ExitCode: 1, JourneysStarted: 100, JourneysFailed: 7},
			kinds: []string{KindJourneys}, sev: []Severity{Fail}, text: []string{"7 journeys failed (7% of 100)."},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := Compute(tt.in)
			if len(got) != len(tt.kinds) {
				t.Fatalf("got %d reasons %+v, want kinds %v", len(got), got, tt.kinds)
			}
			for i, r := range got {
				if r.Kind != tt.kinds[i] || r.Severity != tt.sev[i] {
					t.Errorf("reason %d: %s/%s, want %s/%s", i, r.Kind, r.Severity, tt.kinds[i], tt.sev[i])
				}
			}
			for i, want := range tt.text {
				if !strings.Contains(got[i].Message, want) {
					t.Errorf("reason %d: %q lacks %q", i, got[i].Message, want)
				}
			}
		})
	}
}

func TestObservedAndLimitCarried(t *testing.T) {
	rs := Compute(Input{ExitCode: 1, Objectives: []evidencev0.ObjectiveRecord{{MetricKey: "a.b.latency_nano", Statistic: "p99", Observed: 3, Limit: 2, Comparison: "lte"}}})
	if len(rs) != 1 || rs[0].Observed == nil || *rs[0].Observed != 3 || *rs[0].Limit != 2 || rs[0].Subject != "a.b.latency_nano" || rs[0].Statistic != "p99" {
		t.Fatalf("%+v", rs)
	}
}

func TestTopFailure(t *testing.T) {
	f, ok := TopFailure(map[string]uint64{"journey.failed.timeout": 9, "journey.failed.timeout@a": 4, "journey.failed.timeout@b": 5})
	if !ok || f.Step != "b" || f.Count != 5 || f.Reason != "timeout" {
		t.Errorf("%+v", f)
	}
	f, ok = TopFailure(map[string]uint64{"journey.failed.check": 3})
	if !ok || f.Step != "" || f.Count != 3 {
		t.Errorf("%+v", f)
	}
	if _, ok := TopFailure(nil); ok {
		t.Error("top failure of nothing")
	}
}

// A latency objective that failed because every request failed says so,
// and a queue-wait failure names the fix.
func TestReasonTextNamesTheCause(t *testing.T) {
	key := "s.get.latency_nano"
	rs := Compute(Input{ExitCode: 2,
		Validity:   []evidencev0.ValidityRecord{{Signal: "p99_queue_wait", Observed: 3e9, Limit: 2e6, Comparison: "lte"}},
		Objectives: []evidencev0.ObjectiveRecord{{MetricKey: key, Statistic: "p95", Observed: 400_000, Limit: 50e6, Comparison: "lt"}},
		Counters:   map[string]uint64{key + ".total": 10, key + ".errors": 10},
	})
	if len(rs) != 2 {
		t.Fatalf("reasons %+v", rs)
	}
	if !strings.Contains(rs[0].Message, "--executors") || !strings.Contains(rs[0].Message, "inFlight") {
		t.Fatalf("queue wait reason %q does not name the fix", rs[0].Message)
	}
	if !strings.Contains(rs[1].Message, "every request failed") {
		t.Fatalf("objective reason %q does not say every request failed", rs[1].Message)
	}
}
