package run

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/summary"
)

// run.LoadSummary and summary.LoadVerdict read the same bundle the same
// way: an abortOnFail run is an objective failure (not failed journeys),
// and the interruptions the abort caused do not make it invalid.
func TestBundleReadersAgreeOnAbortRuns(t *testing.T) {
	cases := []struct {
		name     string
		val      []evidencev0.ValidityRecord
		obj      []evidencev0.ObjectiveRecord
		exit     int
		wantExit int
		objFail  bool
		jrnFail  bool
	}{
		{"abort, objective passed at the end",
			[]evidencev0.ValidityRecord{{Signal: "interrupted_journey_rate", Passed: false}, {Signal: "threshold_abort", Passed: true}},
			[]evidencev0.ObjectiveRecord{{Statistic: "p95", Passed: true}}, 1, 1, true, false},
		{"abort, objective failed",
			[]evidencev0.ValidityRecord{{Signal: "threshold_abort", Passed: true}},
			[]evidencev0.ObjectiveRecord{{Statistic: "p95", Passed: false}}, 1, 1, true, false},
		{"failed journeys",
			[]evidencev0.ValidityRecord{{Signal: "missed_arrival_rate", Passed: true}},
			[]evidencev0.ObjectiveRecord{{Statistic: "p95", Passed: true}}, 1, 1, false, true},
		{"invalid",
			[]evidencev0.ValidityRecord{{Signal: "interrupted_journey_rate", Passed: false}},
			nil, 2, 2, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			write := func(name string, v any) {
				b, err := json.Marshal(v)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, name), b, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			obj := tc.obj
			if obj == nil {
				obj = []evidencev0.ObjectiveRecord{}
			}
			write("validity.json", tc.val)
			write("objectives.json", obj)
			write("run.json", map[string]any{"run_id": "r", "exit_code": tc.exit})
			a, err := LoadSummary(dir)
			if err != nil {
				t.Fatal(err)
			}
			b, err := summary.LoadVerdict(dir)
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range []struct {
				who              string
				exit             int
				objFail, jrnFail bool
			}{{"run.LoadSummary", a.ExitCode, a.ObjectiveFail, a.JourneyFail}, {"summary.LoadVerdict", b.ExitCode, b.ObjectiveFail, b.JourneyFail}} {
				if r.exit != tc.wantExit || r.objFail != tc.objFail || r.jrnFail != tc.jrnFail {
					t.Errorf("%s: exit %d objective_fail %v journey_fail %v, want %d %v %v", r.who, r.exit, r.objFail, r.jrnFail, tc.wantExit, tc.objFail, tc.jrnFail)
				}
			}
		})
	}
}
