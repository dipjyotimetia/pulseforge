// Package capacity searches for the highest offered rate a probe still accepts.
package capacity

import (
	"strconv"

	"context"
	"fmt"
	"google.golang.org/protobuf/proto"
	"math"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/engine/run"
)

// Probe reports whether an offered rate met the objective.
type Probe func(ctx context.Context, rate float64) (ok bool, detail string)

// Step is one midpoint probe.
type Step struct {
	Rate   float64
	OK     bool
	Detail string
}

// Result is the search interval after the rounds, the knee, and each probe.
type Result struct {
	Low, High, Knee float64
	Steps           []Step
}

// Discover binary-searches the highest rate whose probe returned ok.
// rounds below 1 means 8. low below 0 or high <= low is an error.
// A cancelled context returns ctx.Err and the steps already taken.
// Knee is the raised lower bound, or 0 when no probe confirmed a rate.
func Discover(ctx context.Context, low, high float64, rounds int, probe Probe) (Result, error) {
	if low < 0 || high <= low {
		return Result{}, fmt.Errorf("capacity: low must be >= 0 and high must be greater than low")
	}
	if probe == nil {
		return Result{}, fmt.Errorf("capacity: nil probe")
	}
	if rounds < 1 {
		rounds = 8
	}
	if ctx == nil {
		ctx = context.Background()
	}
	orig := low
	steps := make([]Step, 0, rounds)
	for i := 0; i < rounds; i++ {
		if err := ctx.Err(); err != nil {
			return resultOf(orig, low, high, steps), err
		}
		mid := (low + high) / 2
		ok, detail := probe(ctx, mid)
		if err := ctx.Err(); err != nil {
			return resultOf(orig, low, high, steps), err
		}
		steps = append(steps, Step{Rate: mid, OK: ok, Detail: detail})
		if ok {
			low = mid
		} else {
			high = mid
		}
	}
	return resultOf(orig, low, high, steps), nil
}

func resultOf(orig, low, high float64, steps []Step) Result {
	knee := 0.0
	if low > orig {
		knee = low
	}
	return Result{Low: low, High: high, Knee: knee, Steps: steps}
}

// ExecuteProbe returns a Probe that runs plan through run.Execute at the
// probed rate: every scenario's workload becomes constant:<rate>/s on a
// copy of the plan. MaxArrivals is rate * window seconds, at least 1.
// HardEnd is window. The probe is ok when Execute returns a nil error and
// exit code 0.
func ExecuteProbe(plan *planv0.Plan, base run.Config, window time.Duration) Probe {
	return func(ctx context.Context, rate float64) (bool, string) {
		cfg := base
		cfg.Plan = atRate(plan, rate)
		n := arrivals(rate, window)
		cfg.MaxArrivals = n
		cfg.HardEnd = window
		if n > 10000 {
			cfg.AllowHighLoad = true
		}
		sum, err := run.Execute(ctx, cfg)
		if err == nil && sum.ExitCode == 0 {
			return true, ""
		}
		if err != nil {
			return false, err.Error()
		}
		return false, fmt.Sprintf("exit %d", sum.ExitCode)
	}
}

func arrivals(rate float64, window time.Duration) uint64 {
	v := rate * window.Seconds()
	if math.IsNaN(v) || math.IsInf(v, 0) || v < 1 {
		return 1
	}
	if v >= float64(math.MaxUint64) {
		return math.MaxUint64
	}
	return uint64(v)
}

// atRate copies plan with every scenario's workload set to a constant
// arrival rate. A nil plan stays nil.
func atRate(plan *planv0.Plan, rate float64) *planv0.Plan {
	if plan == nil {
		return nil
	}
	out := proto.Clone(plan).(*planv0.Plan)
	model := "constant:" + strconv.FormatFloat(rate, 'f', -1, 64) + "/s"
	for _, sc := range out.GetScenarios() {
		sc.WorkloadModel = model
	}
	return out
}
