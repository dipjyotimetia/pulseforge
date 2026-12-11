package verdict

import (
	"encoding/json"
	"testing"

	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
)

// False and zero fields (passed, threshold_id 0, observed 0) are emitted,
// not omitted: a parser must not read a failing record as "passed missing".
func TestSummaryJSONAlwaysEmitsPassedAndThresholdID(t *testing.T) {
	r := Report{
		ExitCode:   2,
		Validity:   []evidencev0.ValidityRecord{{Signal: "missed_arrival_rate", Observed: 0, Limit: 0, Comparison: "lte", Passed: false}},
		Objectives: []evidencev0.ObjectiveRecord{{ThresholdId: 0, MetricKey: "s.get.latency_nano", Statistic: "p99", Observed: 5, Limit: 1, Comparison: "lte", Passed: false}},
	}
	raw, err := r.SummaryJSON()
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Validity   []map[string]any `json:"validity"`
		Objectives []map[string]any `json:"objectives"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"signal", "observed", "limit", "comparison", "passed"} {
		if _, ok := doc.Validity[0][k]; !ok {
			t.Errorf("validity lacks %q: %s", k, raw)
		}
	}
	for _, k := range []string{"threshold_id", "metric_key", "statistic", "observed", "limit", "comparison", "passed"} {
		if _, ok := doc.Objectives[0][k]; !ok {
			t.Errorf("objective lacks %q: %s", k, raw)
		}
	}
	if doc.Objectives[0]["passed"] != false || doc.Objectives[0]["threshold_id"] != float64(0) {
		t.Fatalf("values %v", doc.Objectives[0])
	}
}
