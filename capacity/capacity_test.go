package capacity

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/engine/run"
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
