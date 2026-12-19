package controller

import (
	"cmp"
	"slices"
	"time"

	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
)

// Live per-step fleet percentiles (ADR-027, slice 6). Workers send, with
// each heartbeat, the window's latency of at most the binding's
// live_step_limit steps (those with the most ops in the window); the
// controller adds them into per-step one-second slots, as it does the
// fleet-wide latency, and shows percentiles for its --live-steps steps
// with the most ops since the start. Ranking by run-long volume keeps the
// set of steps a reader sees stable, which ranking by the last window
// would not.
const (
	// DefaultLiveSteps is how many steps the live view shows unless
	// Options.LiveSteps says otherwise.
	DefaultLiveSteps = 10
	// maxLiveSteps caps Options.LiveSteps, which bounds the per-step
	// /metrics series (three quantiles each).
	maxLiveSteps = 100
	// liveStepHeadroom is how many more steps than shown a worker may send
	// per heartbeat, so a shown step is rarely left out of a heartbeat by
	// a worker whose window favoured other steps.
	liveStepHeadroom = 4
	// maxLiveStepLimit caps what a worker sends per heartbeat, whatever
	// the controller asks: each step is at most about 15 KB.
	maxLiveStepLimit = 256
)

// liveSteps is the fleet's rolling per-step latency, by step metric id.
// Every step's run-long count is kept; the rolling slots (about 150 KB a
// step) only for the tracked steps with the most ops, at most
// liveStepHeadroom times the steps shown, so a plan of a thousand steps
// does not cost the controller a thousand step windows.
type liveSteps struct {
	steps   map[uint32]*liveStep
	tracked int
	// partial holds, per one-second slot, the second in which some worker
	// left steps out of its heartbeat (step_latency_omitted).
	partial [liveSlots]int64
}

// liveStep is one step's rolling latency (nil while it is not tracked)
// and its run-long op count.
type liveStep struct {
	lat   *liveLatency
	total uint64
}

// bucketsTotal is the op count of b, zero when b is malformed.
func bucketsTotal(b *workerv0.LatencyBuckets) uint64 {
	if len(b.GetIndexDeltas()) != len(b.GetCounts()) {
		return 0
	}
	var n uint64
	for _, c := range b.GetCounts() {
		n += c
	}
	return n
}

// add folds one heartbeat's per-step windows in at controller time now.
// Metric ids outside the plan are ignored.
func (l *liveSteps) add(steps []*workerv0.StepLatency, omitted uint32, metrics, maxTracked int, now time.Time) {
	if omitted > 0 {
		sec := now.Unix()
		l.partial[int(sec%int64(liveSlots))] = sec
	}
	for _, st := range steps {
		id := st.GetMetricId()
		if id == 0 || int(id) > metrics || st.GetLatency() == nil {
			continue
		}
		if l.steps == nil {
			l.steps = make(map[uint32]*liveStep)
		}
		s := l.steps[id]
		if s == nil {
			s = &liveStep{}
			l.steps[id] = s
		}
		s.total += bucketsTotal(st.GetLatency())
		if s.lat == nil {
			l.track(s, maxTracked)
		}
		if s.lat != nil {
			s.lat.add(st.GetLatency(), now)
		}
	}
}

// track gives s rolling slots: a free one while fewer than maxTracked
// steps have them, else the one of the tracked step with the fewest ops,
// when s has more.
func (l *liveSteps) track(s *liveStep, maxTracked int) {
	if l.tracked < maxTracked {
		s.lat = &liveLatency{}
		l.tracked++
		return
	}
	var low *liveStep
	for _, o := range l.steps {
		if o.lat != nil && (low == nil || o.total < low.total) {
			low = o
		}
	}
	if low != nil && s.total > low.total {
		s.lat, low.lat = low.lat, nil
		*s.lat = liveLatency{}
	}
}

// partialAt reports whether some worker left steps out within the window
// ending at now.
func (l *liveSteps) partialAt(now time.Time) bool {
	sec := now.Unix()
	for _, p := range l.partial {
		if p != 0 && p > sec-int64(liveSlots) && p <= sec {
			return true
		}
	}
	return false
}

// fleetStepsLocked is the live per-step view: the limit steps with the
// most ops since the start, most first. The caller holds m.mu.
func (m *Manager) fleetStepsLocked(now time.Time) []*workerv0.FleetStepLatency {
	if m.liveStepsN <= 0 || len(m.liveSteps.steps) == 0 || m.plan == nil {
		return nil
	}
	ids := make([]uint32, 0, len(m.liveSteps.steps))
	for id, s := range m.liveSteps.steps {
		if s.lat != nil {
			ids = append(ids, id)
		}
	}
	slices.SortFunc(ids, func(a, b uint32) int {
		ta, tb := m.liveSteps.steps[a].total, m.liveSteps.steps[b].total
		if ta != tb {
			return cmp.Compare(tb, ta)
		}
		return cmp.Compare(a, b)
	})
	if len(ids) > m.liveStepsN {
		ids = ids[:m.liveStepsN]
	}
	partial := m.liveSteps.partialAt(now)
	metrics := m.plan.GetMetrics()
	out := make([]*workerv0.FleetStepLatency, 0, len(ids))
	for _, id := range ids {
		s := m.liveSteps.steps[id]
		def := metrics[id-1]
		p50, p95, p99, n := s.lat.percentiles(now)
		out = append(out, &workerv0.FleetStepLatency{
			Scenario: def.GetScenario(), Step: def.GetStep(),
			P50Nano: p50, P95Nano: p95, P99Nano: p99, Samples: n,
			Partial: partial, TotalSamples: s.total,
		})
	}
	return out
}
