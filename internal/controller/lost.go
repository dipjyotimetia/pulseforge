package controller

import (
	"log/slog"
	"math"
	"slices"
	"time"

	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/scheduler"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

// LostLoadShare is the fleet validity signal for the share of the plan's
// load that has no evidence because a worker was lost: the largest, over
// the plan's scenarios, of the scenario's designed load (arrivals, or
// user-seconds for closed-loop users) that lost slots owned over their
// lost windows, divided by the scenario's designed load over the run.
const LostLoadShare = "lost_load_share"

// lostWindow is a part of one worker slot's load that no evidence covers:
// elapsed time [From, To) from the shared start.
type lostWindow struct {
	Slot int `json:"slot"`
	// Reason is "missing" (no upload for the slot: the whole run is lost)
	// or "failover" (the slot's evidence starts when its replacement took
	// over).
	Reason   string  `json:"reason"`
	FromSec  float64 `json:"from_s"`
	ToSec    float64 `json:"to_s"`
	binding  slotBinding
	from, to time.Duration
}

// lossInput is what Finish needs to judge lost workers.
type lossInput struct {
	// maxShare is the operator's tolerance (Options.MaxLostShare). Zero
	// keeps the default: any failover or missing slot makes the fleet
	// invalid.
	maxShare float64
	windows  []lostWindow
	// lateExcluded is the late-start time, in nanoseconds, that
	// replacement holders skipped. Their lost windows already count it,
	// so with a tolerance set it does not also fail late_worker_start.
	lateExcluded uint64
	// wholePlan is set when the run expects at most one worker: a lost
	// slot then owned the whole plan.
	wholePlan bool
}

// lossReport is the lost-load section of fleet.json.
type lossReport struct {
	Share    float64      `json:"lost_load_share"`
	MaxShare float64      `json:"max_lost_share"`
	Windows  []lostWindow `json:"windows"`
	// Scenarios is each scenario's lost share, by scenario index.
	Scenarios []float64 `json:"scenarios"`
}

// lossInputLocked lists the slots' lost windows: a slot that never
// uploaded lost the whole run, and a slot that failed over after the
// start lost everything before its final holder took over (or, if later,
// the late start that holder measured itself). Counts from a lost window
// are never extrapolated: the dead holder's evidence never arrives, so the
// window's load, sent or not, is reported as lost. The caller holds m.mu.
func (m *Manager) lossInputLocked() *lossInput {
	in := &lossInput{maxShare: m.maxLost, wholePlan: m.expected <= 1}
	if m.startAt.IsZero() {
		return in
	}
	for i, sl := range m.slots {
		b, ok := m.slotBindingLocked(i)
		if !ok {
			continue
		}
		w := lostWindow{Slot: i, binding: b}
		switch {
		case !sl.uploaded:
			w.Reason, w.to = "missing", m.hardEnd
		case !sl.takeoverAt.IsZero():
			w.Reason, w.to = "failover", sl.takeoverAt.Sub(m.startAt)
			skipped := m.bundles[sl.holder].counters["late_join_skipped_nano"]
			w.to = max(w.to, time.Duration(skipped))
			in.lateExcluded += skipped
		default:
			continue
		}
		w.to = min(max(w.to, 0), m.hardEnd)
		w.FromSec, w.ToSec = w.from.Seconds(), w.to.Seconds()
		in.windows = append(in.windows, w)
	}
	return in
}

// slotShare is the fraction of scenario sc's load that binding b owns.
func slotShare(b slotBinding, sc uint32, closed bool, users int, whole bool) float64 {
	if whole {
		return 1
	}
	if !slices.Contains(b.scenarios, sc) {
		return 0
	}
	if closed {
		if users <= 0 || b.vuCount == 0 {
			return 0
		}
		return float64(scheduler.ShardUsers(users, b.vuShard, b.vuCount)) / float64(users)
	}
	if b.count <= 1 {
		return 1
	}
	return 1 / float64(b.count)
}

// lostShares is each scenario's lost share of its designed load and the
// largest of them.
func lostShares(plan *planv0.Plan, hardEnd time.Duration, in *lossInput) (worst float64, per []float64) {
	scs := plan.GetScenarios()
	per = make([]float64, len(scs))
	if len(in.windows) == 0 {
		return 0, per
	}
	for i, sc := range scs {
		wl := sc.GetWorkloadModel()
		total, closed, perr := scheduler.PlannedLoad(wl, hardEnd, hardEnd)
		if perr != nil {
			// A share that cannot be computed counts as all lost: the
			// tolerance never passes a loss nobody measured.
			per[i], worst = 1, 1
			continue
		}
		if total <= 0 {
			continue
		}
		users := 0
		if closed {
			v, _, _ := scheduler.ParseVUs(wl)
			users = v.Users
		}
		var lost float64
		for _, w := range in.windows {
			share := slotShare(w.binding, uint32(i), closed, users, in.wholePlan)
			if share == 0 || w.to <= w.from {
				continue
			}
			a, _, _ := scheduler.PlannedLoad(wl, hardEnd, w.from)
			b, _, _ := scheduler.PlannedLoad(wl, hardEnd, w.to)
			lost += share * (b - a)
		}
		per[i] = min(lost/total, 1)
		worst = max(worst, per[i])
	}
	return worst, per
}

// lossValidity judges the lost share. Without a tolerance it only records
// the share (the run is already invalid for worker_failover or
// missing_worker_evidence). With one, those two are not gates of their
// own: lost_load_share must stay within the tolerance instead.
func lossValidity(report *verdict.Report, plan *planv0.Plan, hardEnd time.Duration, in *lossInput) *lossReport {
	if in == nil || (len(in.windows) == 0 && in.maxShare <= 0) {
		return nil
	}
	share, per := lostShares(plan, hardEnd, in)
	limit := max(in.maxShare, 0)
	// Round to a millionth so a share computed as 0.0100000001 for a
	// tolerance of 0.01 is not refused for floating point noise.
	observed := math.Round(share*1e6) / 1e6
	passed := observed <= limit
	if in.maxShare <= 0 && len(in.windows) > 0 {
		passed = false
	}
	report.Validity = append(report.Validity, evidencev0.ValidityRecord{Signal: LostLoadShare, Observed: observed, Limit: limit, Comparison: "lte", Passed: passed})
	if !passed {
		markInvalid(report)
	}
	return &lossReport{Share: observed, MaxShare: limit, Windows: in.windows, Scenarios: per}
}

// tolerateLossLocked is stopOnWorkerLossLocked's path when the operator
// set a lost-share tolerance: the lost slots are recorded and the rest of
// the fleet keeps running; Finish judges the share they owned.
func (m *Manager) tolerateLossLocked(lost []int) {
	m.eventLocked(slog.LevelWarn, evRunWorkerLost, "strict run: a worker was lost after start; the rest keep running and the verdict judges the lost share",
		slog.Any("lost_slots", lost), slog.Float64("max_lost_share", m.maxLost))
}
