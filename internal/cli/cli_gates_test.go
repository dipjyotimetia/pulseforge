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
	// Every signal the docs promise an override for takes one.
	g, err = parseGates([]string{"generator_resource_faults=off", "ops.cut_off=lte:5", "ops.failed.cut_off=lte:0"})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := g["generator_resource_faults"]; ok || g["ops.cut_off"].Limit != 5 {
		t.Fatalf("overrides: %v", g)
	}
	if _, err := parseGates([]string{"generator_resource_faults=lte:3"}); err != nil {
		t.Fatal(err)
	}
	// no_load_offered is not a gate: a run that sent nothing cannot pass.
	for _, bad := range []string{"p99_schedulr_lag=lte:1", "p99_scheduler_lag=less:1", "p99_scheduler_lag", "no_load_offered=off"} {
		if _, err := parseGates([]string{bad}); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}
