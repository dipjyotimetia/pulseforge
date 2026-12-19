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
		cfg.executorMax = ExecutorCeiling(cfg.Plan, cfg.Scenarios)
		cfg.Executors = min(cfg.executorMax, initialExecutors)
	}
	if cfg.RunID == "" {
		cfg.RunID = fmt.Sprintf("run-%d", time.Now().UnixNano())
	}
	if cfg.OutDir == "" {
		cfg.OutDir = "evidence"
	}
	if cfg.Debug {
		cfg.Executors = 1
		cfg.executorMax = 0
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
	// truncated is how many designed arrivals an explicit budget cuts,
	// over the whole run (for the warning).
	truncated uint64
	// truncatedShard is this shard's share of truncated: the cut arrival
	// indexes it owns. It is what the evidence records, so a fleet's
	// merged counter is the whole cut, not one copy per worker.
	truncatedShard uint64
	explicit       bool
	// cuts lists the scenarios whose designed shape the run's end cuts.
	cuts []profileCut
}

// profileCut is one scenario whose designed shape (a stages: profile or a
// user ramp) lasts longer than the run.
type profileCut struct {
	scenario   string
	span       time.Duration
	closedLoop bool
	// beyond is about how many designed arrivals are never scheduled,
	// for the whole run; zero for closed-loop users.
	beyond uint64
}

// profileCuts lists the selected scenarios whose shape lasts longer than
// window: a user ramp, or a stages: profile that still designs arrivals
// after window.
func profileCuts(plan *planv0.Plan, window time.Duration, only []uint32) ([]profileCut, error) {
	var cuts []profileCut
	names := scenarioNames(plan)
	for i, sc := range plan.GetScenarios() {
		if sc == nil || !scenarioSelected(only, uint32(i)) {
			continue
		}
		span, ok, err := scheduler.ProfileSpan(sc.GetWorkloadModel())
		if err != nil {
			return nil, err
		}
		if !ok || span <= window {
			continue
		}
		_, closed, _ := scheduler.ParseVUs(sc.GetWorkloadModel())
		beyond, err := scheduler.ArrivalsBeyond(sc.GetWorkloadModel(), window, 0, 1)
		if err != nil {
			return nil, err
		}
		if !closed && beyond == 0 {
			// The cut tail designs nothing (a final stage at 0/s).
			continue
		}
		cuts = append(cuts, profileCut{scenario: names[i], span: span, closedLoop: closed, beyond: beyond})
	}
	return cuts, nil
}

// beyondEnd is how many designed arrivals of the selected stages:
// scenarios that shard id of count owns fall after window.
func beyondEnd(plan *planv0.Plan, window time.Duration, only []uint32, id, count uint32) (uint64, error) {
	var total uint64
	for i, sc := range plan.GetScenarios() {
		if sc == nil || !scenarioSelected(only, uint32(i)) {
			continue
		}
		n, err := scheduler.ArrivalsBeyond(sc.GetWorkloadModel(), window, id, count)
		if err != nil {
			return 0, err
		}
		total += n
	}
	return total, nil
}

// warning is the warning for the cut; source says where the run's length
// came from.
func (c profileCut) warning(window time.Duration, source string) string {
	if c.closedLoop {
		return fmt.Sprintf("scenario %s: its user ramp lasts %s but the run ends after %s (%s): later user targets are never reached", c.scenario, c.span, window.Round(time.Millisecond), source)
	}
	return fmt.Sprintf("scenario %s: its stages last %s but the run ends after %s (%s): about %d arrivals designed after that are never sent", c.scenario, c.span, window.Round(time.Millisecond), source, c.beyond)
}

// hardEndSource says where a run's length came from, for a warning.
func hardEndSource(cfg Config) string {
	switch {
	case cfg.HardEnd > 0:
		return "--duration"
	case cfg.Plan.GetHeader().GetHardEndUnixNano() > 0:
		return "the plan's hardEnd"
	default:
		return fmt.Sprintf("no hardEnd is set, so the %s default applies", defaultHardEnd)
	}
}

// PlanRunLength is how long a run of plan lasts from now with no override:
// the plan's hard end (an absolute one counted as the time left), else the
// default.
func PlanRunLength(plan *planv0.Plan, now time.Time) time.Duration {
	return planHardEnd(Config{Plan: plan}, now)
}

// PlanRunLengthSource says where PlanRunLength came from, for a warning.
func PlanRunLengthSource(plan *planv0.Plan) string {
	return hardEndSource(Config{Plan: plan})
}

// ProfileWarnings lists a warning for each selected scenario whose stages
// or user ramp last longer than a run of length hard, where source says
// where hard came from. A fleet's coordinator prints these once; its
// workers do not.
func ProfileWarnings(plan *planv0.Plan, hard time.Duration, only []uint32, source string) ([]string, error) {
	cuts, err := profileCuts(plan, hard, only)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(cuts))
	for _, c := range cuts {
		out = append(out, c.warning(hard, source))
	}
	return out, nil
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
		b.truncatedShard = truncatedShare(cfg, b.window, b.maxArrivals)
	}
	if !cfg.Debug {
		if b.cuts, err = profileCuts(cfg.Plan, b.window, cfg.Scenarios); err != nil {
			return arrivalBudget{}, err
		}
	}
	return b, nil
}

// truncatedShare is how many of the arrival indexes an explicit cap of
// limit per scenario cuts (indexes limit and up, below what the profile
// schedules over window) shard cfg.ShardID of cfg.ShardCount owns.
func truncatedShare(cfg Config, window time.Duration, limit uint64) uint64 {
	var total uint64
	for i, sc := range cfg.Plan.GetScenarios() {
		if sc == nil || !scenarioSelected(cfg.Scenarios, uint32(i)) {
			continue
		}
		_, n, err := scheduler.ExpectedArrivals(&planv0.Plan{Scenarios: []*planv0.Scenario{sc}}, window, nil)
		if err != nil || n <= limit {
			continue
		}
		total += scheduler.ShardOwned(n, cfg.ShardID, cfg.ShardCount) - scheduler.ShardOwned(limit, cfg.ShardID, cfg.ShardCount)
	}
	return total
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
	// A fleet worker sees only its shard and every worker would print the
	// same warning; the coordinator (typhon local) prints it once.
	if cfg.AwaitStart == nil && cfg.HardEndUnix == 0 && cfg.Status != nil {
		for _, c := range b.cuts {
			fmt.Fprintf(cfg.Status, "warning: %s\n", c.warning(b.window, hardEndSource(cfg)))
		}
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
