package cli

import (
	"strings"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/capacity"
)

// The pre-check counts every scenario: two at 3,000,000/s over 20s are
// 120,000,000 arrivals in all, past the guard, though each alone is
// 60,000,000.
func TestCapacityProbeLoadCountsAllScenarios(t *testing.T) {
	plan := &planv0.Plan{Scenarios: []*planv0.Scenario{{}, {}}}
	n := capacity.ProbeArrivals(plan, nil, 3_000_000, 20*time.Second)
	if err := checkProbeLoad(n, false); err == nil || !strings.Contains(err.Error(), "120000000") {
		t.Fatalf("checkProbeLoad(%d, false) = %v, want a refusal naming 120000000", n, err)
	}
	if err := checkProbeLoad(n, true); err != nil {
		t.Fatalf("checkProbeLoad(%d, true) = %v, want nil", n, err)
	}
}
