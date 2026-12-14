package run

import (
	"fmt"
	"io"
	"time"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/scheduler"
)

// withDefaults fills the Config fields Execute derives when they are unset.
// --debug runs one executor whatever the pool size would be.
func withDefaults(cfg Config) Config {
	if cfg.Executors <= 0 {
		cfg.Executors = DefaultExecutors(cfg.Plan, cfg.Scenarios)
	}
	if cfg.RunID == "" {
		cfg.RunID = fmt.Sprintf("run-%d", time.Now().UnixNano())
	}
	if cfg.OutDir == "" {
		cfg.OutDir = "evidence"
	}
	if cfg.Debug {
		cfg.Executors = 1
	}
	return cfg
}

// planHardEnd is the run's length as configured at now: cfg.HardEnd, else
// the plan's hard end (a duration, or an absolute Unix deadline counted as
// the time left), else defaultHardEnd.
func planHardEnd(cfg Config, now time.Time) time.Duration {
	hard := cfg.HardEnd
	if raw := cfg.Plan.GetHeader().GetHardEndUnixNano(); hard <= 0 && raw > 0 {
		// The plan's hard end is either a duration or an absolute Unix
		// deadline; an absolute one sizes the budget by the time left.
		if raw >= unixDeadlineFloor {
			hard = time.Unix(0, raw).Sub(now)
		} else {
			hard = time.Duration(raw)
		}
	}
	if hard <= 0 {
		hard = defaultHardEnd
	}
	return hard
}

// budgetWindow is the window the arrival budget is sized over. A worker's
// absolute deadline can shorten it; a worker of a distributed run sizes it
// over the whole scheduled window, because a late joiner's skipped
// arrivals use up the budget too.
func budgetWindow(cfg Config, hard time.Duration, now time.Time) time.Duration {
	window := hard
	if cfg.HardEndUnix > 0 {
		if remain := time.Unix(0, cfg.HardEndUnix).Sub(now); remain < window {
			window = remain
		}
		// A distributed worker's arrival indexes count from the run's
		// scheduled start, and a late joiner skips the ones already due
		// (see skipBefore in startTimeline). Those skipped indexes use up
		// the budget too, so size it over the whole scheduled window, not
		// over what is left, or a failover replacement sends almost nothing.
		if cfg.StartUnixNano > 0 && cfg.HardEndUnix > cfg.StartUnixNano {
			if full := time.Duration(cfg.HardEndUnix - cfg.StartUnixNano); full > window {
				window = full
			}
		}
	}
	return window
}

// arrivalBudget is how many arrivals a run may schedule and how that
// compares with what the profile designs.
type arrivalBudget struct {
	// hard is the run length the budget was sized from.
	hard time.Duration
	// window is the span the profile's arrivals were counted over.
	window time.Duration
	// maxArrivals is the per-scenario arrival cap handed to the scheduler.
	maxArrivals uint64
	// expectPer is the largest number of arrivals any one scenario designs.
	expectPer uint64
	// planned is the total the scheduler will offer under maxArrivals.
	planned uint64
	// truncated is how many designed arrivals an explicit budget cuts.
	truncated uint64
	explicit  bool
}

// planBudget sizes the arrival budget: every open-loop scenario gets what
// it schedules over the window, so a run is never cut short silently,
// unless MaxArrivals (or --debug) sets an explicit cap.
func planBudget(cfg Config, now time.Time) (arrivalBudget, error) {
	b := arrivalBudget{hard: planHardEnd(cfg, now)}
	b.window = budgetWindow(cfg, b.hard, now)
	expectTotal, expectPer, err := scheduler.ExpectedArrivals(cfg.Plan, b.window, cfg.Scenarios)
	if err != nil {
		return arrivalBudget{}, err
	}
	b.expectPer = expectPer
	b.maxArrivals = cfg.MaxArrivals
	b.explicit = b.maxArrivals > 0
	if !b.explicit {
		b.maxArrivals = max(expectPer, 1)
	}
	if cfg.Debug {
		b.maxArrivals = 1
		b.explicit = true
	}
	b.planned = expectTotal
	if b.explicit && b.maxArrivals < expectPer {
		b.planned = 0
		for _, n := range perScenarioCap(cfg.Plan, b.window, cfg.Scenarios, b.maxArrivals) {
			b.planned += n
		}
	}
	if b.explicit && !cfg.Debug && b.maxArrivals < expectPer {
		b.truncated = expectTotal - b.planned
	}
	return b, nil
}

// overSafetyCap reports whether the budget passes the local safety cap.
func (b arrivalBudget) overSafetyCap() bool {
	return b.maxArrivals > safetyCap || b.planned > safetyCap
}

// check refuses a budget above the safety cap without AllowHighLoad and
// writes the warnings a bypassed cap or a truncating budget deserve.
// A distributed worker's budget counts its scenarios at the fleet's full
// rate, not its shard's share: the cap guards what the run as a whole
// sends, as the guide's "arrivals in all" says, and does not grow with
// the number of workers.
func (b arrivalBudget) check(cfg Config) error {
	if b.overSafetyCap() && !cfg.AllowHighLoad {
		return fmt.Errorf("run: this profile schedules about %d arrivals over %s, above the local safety cap of %d; pass --allow-high-load to run it", max(b.planned, b.maxArrivals), b.window.Round(time.Millisecond), safetyCap)
	}
	if b.overSafetyCap() && cfg.AllowHighLoad && cfg.Status != nil {
		fmt.Fprintf(cfg.Status, "warning: --allow-high-load is set; local safety cap of %d arrivals is bypassed\n", safetyCap)
	}
	if b.truncated > 0 && cfg.Status != nil {
		fmt.Fprintf(cfg.Status, "warning: --max-arrivals %d stops a scenario early: the profile schedules about %d arrivals over %s, so about %d are never sent\n", b.maxArrivals, b.expectPer, b.window.Round(time.Millisecond), b.truncated)
	}
	return nil
}

// runDeadline fixes the run's end once start-up prompts are done: the
// remaining run length and the absolute hard end in Unix nanoseconds. A
// worker's HardEndUnix or an absolute plan deadline wins over hard.
func runDeadline(cfg Config, hard time.Duration, wallStart time.Time) (time.Duration, int64) {
	var hardEndUnix int64
	if cfg.HardEndUnix > 0 {
		hardEndUnix = cfg.HardEndUnix
		if remain := time.Unix(0, hardEndUnix).Sub(wallStart); remain < hard {
			hard = remain
		}
	} else if raw := cfg.Plan.GetHeader().GetHardEndUnixNano(); raw >= unixDeadlineFloor {
		hardEndUnix = raw
		hard = time.Unix(0, raw).Sub(wallStart)
	} else {
		hardEndUnix = wallStart.Add(hard).UnixNano()
	}
	if hard <= 0 {
		hard = time.Millisecond
	}
	return hard, hardEndUnix
}

// graceFor is the graceful stop after the schedule ends: none when the run
// has an absolute deadline, unless the deadline is a distributed worker's
// hard end and its controller waits out the graceful stop after it.
func graceFor(cfg Config) time.Duration {
	if PlanHasAbsoluteHardEnd(cfg.Plan) {
		return 0
	}
	if cfg.HardEndUnix > 0 && !cfg.GraceAfterHardEnd {
		return 0
	}
	return gracefulStop(cfg)
}

// PlanHasAbsoluteHardEnd reports whether the plan uses a fixed wall-clock
// deadline instead of a duration from the start.
func PlanHasAbsoluteHardEnd(plan *planv0.Plan) bool {
	return plan.GetHeader().GetHardEndUnixNano() >= unixDeadlineFloor
}

// PlanGracefulStop is the graceful stop a run of plan gets with no config
// override: the largest gracefulStop any scenario sets, else
// DefaultGracefulStop. It is zero for a plan with an absolute hard end.
// The controller allows this long after the fleet's hard end for journeys
// in flight to finish.
func PlanGracefulStop(plan *planv0.Plan) time.Duration {
	if PlanHasAbsoluteHardEnd(plan) {
		return 0
	}
	return gracefulStop(Config{Plan: plan})
}

// warnAll writes each warning on its own line to w, if w is set.
func warnAll(w io.Writer, warnings []string) {
	if w == nil {
		return
	}
	for _, s := range warnings {
		fmt.Fprintf(w, "warning: %s\n", s)
	}
}
