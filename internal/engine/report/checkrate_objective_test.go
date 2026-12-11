package report

import (
	"testing"

	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/verdict"
)

// A check-rate threshold (statistic "rate": the pass fraction of
// checks.<name>) that failed because every check failed has observed 0.
// The thresholds table must show 0%, not "no samples": 100 checks ran.
func TestCheckRateObjectiveShownAsNoSamples(t *testing.T) {
	ev := &Evidence{
		Counters: map[string]uint64{"checks.status_ok.total": 100, "checks.status_ok.pass": 0},
		Report: verdict.Report{ExitCode: 1, ObjectiveFail: true, Objectives: []evidencev0.ObjectiveRecord{{
			MetricKey: "checks.status_ok", Statistic: "rate", Observed: 0, Limit: 0.99, Comparison: "gte", Passed: false,
		}}},
	}
	rows := objectiveRows(ev)
	if len(rows) != 1 {
		t.Fatalf("rows %+v", rows)
	}
	if rows[0].Observed != "0%" {
		t.Fatalf("check-rate threshold observed %q, want %q (100 checks ran, all failed)", rows[0].Observed, "0%")
	}
}
