package cli

import (
	"strings"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/capacity"
)

// The pre-check counts every scenario: two at 30,000/s over 20s are
// 1,200,000 arrivals in all, past the guard, though each alone is 600,000.
func TestCapacityProbeLoadCountsAllScenarios(t *testing.T) {
	plan := &planv0.Plan{Scenarios: []*planv0.Scenario{{}, {}}}
	n := capacity.ProbeArrivals(plan, nil, 30000, 20*time.Second)
	if err := checkProbeLoad(n, false); err == nil || !strings.Contains(err.Error(), "1200000") {
		t.Fatalf("checkProbeLoad(%d, false) = %v, want a refusal naming 1200000", n, err)
	}
	if err := checkProbeLoad(n, true); err != nil {
		t.Fatalf("checkProbeLoad(%d, true) = %v, want nil", n, err)
	}
}
