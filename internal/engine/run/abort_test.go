package run

import (
	"testing"

	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

func TestAbortPlanKeepsOnlyAbortThresholds(t *testing.T) {
	if abortPlan(&planv0.Plan{Thresholds: []*planv0.Threshold{{Statistic: "p99"}}}) != nil {
		t.Fatal("a plan without abortOnFail thresholds needs no abort checks")
	}
	p := abortPlan(&planv0.Plan{Thresholds: []*planv0.Threshold{{Statistic: "p99"}, {Statistic: "p95", AbortOnFail: true}}})
	if p == nil || len(p.Thresholds) != 1 || p.Thresholds[0].GetStatistic() != "p95" {
		t.Fatalf("abortPlan = %v", p)
	}
}

func TestJudgeAbort(t *testing.T) {
	base := verdict.Report{Validity: []evidencev0.ValidityRecord{
		{Signal: "interrupted_journey_rate", Passed: false},
		{Signal: "missed_arrival_rate", Passed: true},
	}, ExitCode: 2, Invalid: true}
	got := judgeAbort(base, "p95 too high")
	if got.ExitCode != 1 || got.Invalid || !got.ObjectiveFail {
		t.Fatalf("an abort's own interruptions make it invalid: %+v", got)
	}
	base.Validity = append(base.Validity, evidencev0.ValidityRecord{Signal: "p99_scheduler_lag", Passed: false})
	if got := judgeAbort(base, "x"); got.ExitCode != 2 || !got.Invalid {
		t.Fatalf("another failed gate must keep the run invalid: %+v", got)
	}
	if got := judgeAbort(verdict.Report{ExitCode: 0}, ""); got.ExitCode != 0 {
		t.Fatal("no abort changed the verdict")
	}
}
