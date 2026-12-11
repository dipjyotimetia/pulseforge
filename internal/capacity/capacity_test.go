package capacity

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/run"
)

func TestDiscoverKnee(t *testing.T) {
	ctx := context.Background()
	probe := func(_ context.Context, rate float64) (bool, string) {
		return rate <= 50, ""
	}
	got, err := Discover(ctx, 1, 100, 10, probe)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Steps) != 10 {
		t.Fatalf("steps %d", len(got.Steps))
	}
	if math.Abs(got.Knee-50)/50 > 0.05 {
		t.Fatalf("knee %v", got.Knee)
	}
}

func TestDiscoverAlwaysFail(t *testing.T) {
	rounds := 6
	got, err := Discover(context.Background(), 1, 100, rounds, func(context.Context, float64) (bool, string) {
		return false, "no"
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.Knee != 0 || len(got.Steps) != rounds {
		t.Fatalf("knee %v steps %d", got.Knee, len(got.Steps))
	}
}

func TestDiscoverDefaultRounds(t *testing.T) {
	got, err := Discover(context.Background(), 0, 1, 0, func(context.Context, float64) (bool, string) {
		return false, ""
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Steps) != 8 || got.Knee != 0 {
		t.Fatalf("%+v", got)
	}
}

func TestDiscoverBounds(t *testing.T) {
	if _, err := Discover(context.Background(), -1, 10, 2, func(context.Context, float64) (bool, string) {
		return true, ""
	}); err == nil {
		t.Fatal("expected low error")
	}
	if _, err := Discover(context.Background(), 5, 5, 2, func(context.Context, float64) (bool, string) {
		return true, ""
	}); err == nil {
		t.Fatal("expected high error")
	}
}

func TestDiscoverCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := Discover(ctx, 1, 100, 10, func(context.Context, float64) (bool, string) {
		t.Fatal("probe should not run")
		return true, ""
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err %v", err)
	}
}

func TestExecuteProbeNilPlan(t *testing.T) {
	probe := ExecuteProbe(nil, run.Config{}, time.Second)
	ok, detail := probe(context.Background(), 10)
	if ok || detail == "" {
		t.Fatalf("ok %v detail %q", ok, detail)
	}
	if arrivals(50, time.Second) != 50 {
		t.Fatalf("arrivals %d", arrivals(50, time.Second))
	}
	if arrivals(0.1, time.Millisecond) != 1 {
		t.Fatal("expected minimum 1 arrival")
	}
}

func TestAtRateOverridesEveryScenario(t *testing.T) {
	plan := &planv0.Plan{Scenarios: []*planv0.Scenario{{WorkloadModel: "constant:5/s"}, {WorkloadModel: "poisson:2/s"}}}
	got := atRate(plan, 37.5)
	for i, sc := range got.GetScenarios() {
		if sc.GetWorkloadModel() != "constant:37.5/s" {
			t.Fatalf("scenario %d model %q", i, sc.GetWorkloadModel())
		}
	}
	if plan.GetScenarios()[0].GetWorkloadModel() != "constant:5/s" {
		t.Fatal("original plan was changed")
	}
	if atRate(nil, 1) != nil {
		t.Fatal("nil plan")
	}
}

func TestArrivals(t *testing.T) {
	tests := []struct {
		name   string
		rate   float64
		window time.Duration
		want   uint64
	}{
		{"exact", 50, time.Second, 50},
		{"truncates", 2.5, 3 * time.Second, 7},
		{"floor of one", 0.1, time.Millisecond, 1},
		{"zero", 0, time.Minute, 1},
		{"negative", -5, time.Minute, 1},
		{"nan", math.NaN(), time.Second, 1},
		{"inf", math.Inf(1), time.Second, 1},
		{"saturates", 1e30, time.Second, math.MaxUint64},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Arrivals(tt.rate, tt.window); got != tt.want {
				t.Fatalf("Arrivals(%v, %v) = %d, want %d", tt.rate, tt.window, got, tt.want)
			}
		})
	}
}

func TestDiscoverNilProbe(t *testing.T) {
	if _, err := Discover(t.Context(), 0, 10, 2, nil); err == nil {
		t.Fatal("nil probe: want an error")
	}
}

func TestDiscoverCanceledDuringProbe(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	calls := 0
	res, err := Discover(ctx, 0, 100, 10, func(context.Context, float64) (bool, string) {
		calls++
		if calls == 2 {
			cancel()
		}
		return true, ""
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err %v", err)
	}
	if len(res.Steps) != 1 || res.Knee != 50 {
		t.Fatalf("result %+v: want the one step taken before the cancel", res)
	}
}
