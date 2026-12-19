package cli

import (
	"testing"

	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

func TestGateFlagsMergeOverDefaults(t *testing.T) {
	g, err := parseGates([]string{"p99_scheduler_lag=lte:5000000"})
	if err != nil {
		t.Fatal(err)
	}
	if g["p99_scheduler_lag"].Limit != 5e6 {
		t.Fatalf("lag gate %+v", g["p99_scheduler_lag"])
	}
	for _, keep := range []string{"missed_arrival_rate", "in_flight_ceiling_hit", "adapter_backpressure_time_fraction"} {
		if _, ok := g[keep]; !ok {
			t.Fatalf("--gate dropped the default %s gate", keep)
		}
	}
	g, err = parseGates([]string{"in_flight_ceiling_hit=off"})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := g["in_flight_ceiling_hit"]; ok || len(g) != len(verdict.DefaultGates())-1 {
		t.Fatalf("off: %v", g)
	}
	for _, bad := range []string{"p99_schedulr_lag=lte:1", "p99_scheduler_lag=less:1", "p99_scheduler_lag"} {
		if _, err := parseGates([]string{bad}); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}
