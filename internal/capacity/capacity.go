// Package capacity searches for the highest offered rate a probe still accepts.
package capacity

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"time"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"google.golang.org/protobuf/proto"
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
		return Result{}, errors.New("capacity: low must be >= 0 and high must be greater than low")
	}
	if probe == nil {
		return Result{}, errors.New("capacity: nil probe")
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
	return ExecuteProbeWith(plan, base, window, ProbeOptions{AutoHighLoad: true})
}

// ProbeRun is one probe's run through run.Execute.
type ProbeRun struct {
	Index   int
	Rate    float64
	Summary run.Summary
	Err     error
}

// ProbeOptions adjusts ExecuteProbeWith.
type ProbeOptions struct {
	// OutDir names the evidence directory of probe i; nil keeps
	// base.OutDir for every probe.
	OutDir func(i int, rate float64) string
	// Observe, when set, sees every probe's run.
	Observe func(ProbeRun)
	// AutoHighLoad allows a probe past the run.SafetyCap arrival guard without
	// base.AllowHighLoad. Callers that take the user's consent leave it off.
	AutoHighLoad bool
}

// Arrivals is how many arrivals a probe at rate schedules over window.
func Arrivals(rate float64, window time.Duration) uint64 { return arrivals(rate, window) }

// ExecuteProbeWith is ExecuteProbe with per-probe evidence directories and
// an observer.
func ExecuteProbeWith(plan *planv0.Plan, base run.Config, window time.Duration, opt ProbeOptions) Probe {
	i := 0
	return func(ctx context.Context, rate float64) (bool, string) {
		cfg := base
		cfg.Plan = atRate(plan, rate)
		n := arrivals(rate, window)
		cfg.MaxArrivals = n
		cfg.HardEnd = window
		// The run's safety cap counts arrivals across all scenarios.
		if ProbeArrivals(plan, cfg.Scenarios, rate, window) > run.SafetyCap && opt.AutoHighLoad {
			cfg.AllowHighLoad = true
		}
		if opt.OutDir != nil {
			cfg.OutDir = opt.OutDir(i, rate)
		}
		sum, err := run.Execute(ctx, cfg)
		if opt.Observe != nil {
			opt.Observe(ProbeRun{Index: i, Rate: rate, Summary: sum, Err: err})
		}
		i++
		if err == nil && sum.ExitCode == 0 {
			return true, ""
		}
		if err != nil {
			return false, err.Error()
		}
		return false, fmt.Sprintf("exit %d", sum.ExitCode)
	}
}

// ProbeArrivals is how many arrivals a probe at rate schedules over window
// in all: every selected scenario of plan (all when only is empty) runs at
// rate, and the run's safety cap counts the total.
func ProbeArrivals(plan *planv0.Plan, only []uint32, rate float64, window time.Duration) uint64 {
	n := arrivals(rate, window)
	var k uint64
	for i, sc := range plan.GetScenarios() {
		if sc == nil || (len(only) > 0 && !slices.Contains(only, uint32(i))) {
			continue
		}
		k++
	}
	if k <= 1 {
		return n
	}
	if n > math.MaxUint64/k {
		return math.MaxUint64
	}
	return n * k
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
	// The copy is a different plan: stamp its own digest, so its evidence
	// does not claim the original's.
	if sum, err := canonical.Digest(out); err == nil {
		if out.Header == nil {
			out.Header = &planv0.Header{}
		}
		out.Header.ContentDigest = append([]byte(nil), sum[:]...)
	}
	return out
}
