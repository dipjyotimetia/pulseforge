package controller

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/scheduler"
)

// Assignment is one worker slot's scenario shard.
type Assignment struct {
	WorkerSlot    uint32
	ScenarioIndex uint32
	ShardID       uint32
	ShardCount    uint32
}

// Assign spreads workers across scenarios of equal weight.
// The result length is max(workers, scenarios). workers < 1 or scenarios < 1
// returns an error. When workers >= scenarios, slot i runs scenario i%scenarios
// and shard ids are unique inside that scenario. When workers < scenarios, entry
// i is worker i%workers, scenario i, shard 0 of 1, so every scenario is covered.
func Assign(workers, scenarios int) ([]Assignment, error) {
	if scenarios < 1 {
		return nil, fmt.Errorf("controller: workers and scenarios must be positive")
	}
	w := make([]float64, scenarios)
	for i := range w {
		w[i] = 1
	}
	return AssignWeighted(workers, w)
}

// AssignWeighted spreads workers across scenarios in proportion to each
// scenario's weight (its expected arrival rate), so a heavy scenario gets
// more shards than a light one instead of an equal head count.
//
// When workers >= scenarios every scenario gets at least one worker and the
// rest go by largest remainder of workers*weight/total; slots are laid out
// round-robin over the scenarios, so equal weights give Assign's layout.
// When workers < scenarios each scenario runs unsharded on one worker, and
// scenarios go heaviest first to the least-loaded worker. Weights that are
// not positive count as the smallest positive weight given, or 1.
func AssignWeighted(workers int, weights []float64) ([]Assignment, error) {
	scenarios := len(weights)
	if workers < 1 || scenarios < 1 {
		return nil, fmt.Errorf("controller: workers and scenarios must be positive")
	}
	w := normalizeWeights(weights)
	if workers < scenarios {
		order := make([]int, scenarios)
		for i := range order {
			order[i] = i
		}
		slices.SortStableFunc(order, func(a, b int) int { return cmp.Compare(w[b], w[a]) })
		load := make([]float64, workers)
		out := make([]Assignment, scenarios)
		for _, sc := range order {
			best := 0
			for k := 1; k < workers; k++ {
				if load[k] < load[best] {
					best = k
				}
			}
			load[best] += w[sc]
			out[sc] = Assignment{WorkerSlot: uint32(best), ScenarioIndex: uint32(sc), ShardID: 0, ShardCount: 1}
		}
		return out, nil
	}
	counts := weightedCounts(workers, w)
	left := append([]uint32(nil), counts...)
	seen := make([]uint32, scenarios)
	out := make([]Assignment, 0, workers)
	for len(out) < workers {
		for sc := 0; sc < scenarios && len(out) < workers; sc++ {
			if left[sc] == 0 {
				continue
			}
			left[sc]--
			out = append(out, Assignment{
				WorkerSlot:    uint32(len(out)),
				ScenarioIndex: uint32(sc),
				ShardID:       seen[sc],
				ShardCount:    counts[sc],
			})
			seen[sc]++
		}
	}
	return out, nil
}

// weightedCounts splits workers over scenarios: one each, then the rest by
// largest remainder of the weight share. Ties go to the lower index.
func weightedCounts(workers int, w []float64) []uint32 {
	n := len(w)
	counts := make([]uint32, n)
	for i := range counts {
		counts[i] = 1
	}
	extra := workers - n
	if extra <= 0 {
		return counts
	}
	var total float64
	for _, x := range w {
		total += x
	}
	// Each scenario's ideal share of all workers, less the one it has.
	type rem struct {
		idx  int
		frac float64
	}
	rems := make([]rem, n)
	given := 0
	for i, x := range w {
		ideal := float64(workers)*x/total - 1
		if ideal < 0 {
			ideal = 0
		}
		whole := int(math.Floor(ideal))
		if given+whole > extra {
			whole = extra - given
		}
		counts[i] += uint32(whole)
		given += whole
		rems[i] = rem{idx: i, frac: ideal - float64(whole)}
	}
	slices.SortStableFunc(rems, func(a, b rem) int { return cmp.Compare(b.frac, a.frac) })
	for k := 0; given < extra; k = (k + 1) % n {
		counts[rems[k].idx]++
		given++
	}
	return counts
}

func normalizeWeights(in []float64) []float64 {
	minPos := 0.0
	for _, x := range in {
		if x > 0 && !math.IsInf(x, 0) && (minPos == 0 || x < minPos) {
			minPos = x
		}
	}
	if minPos == 0 {
		minPos = 1
	}
	out := make([]float64, len(in))
	for i, x := range in {
		switch {
		case math.IsNaN(x) || x <= 0:
			out[i] = minPos
		case math.IsInf(x, 0):
			out[i] = math.MaxFloat64 / float64(len(in)+1)
		default:
			out[i] = x
		}
	}
	return out
}

// slotBinding is everything one worker slot runs: the scenarios, the
// open-loop shard, and its share of every closed-loop scenario's users.
type slotBinding struct {
	// scenarios lists the slot's scenario indices in ascending order.
	scenarios []uint32
	// scenario is the slot's first open-loop scenario, or its first
	// closed-loop one when it has none. Its lease is fenced on scenario
	// and shard.
	scenario uint32
	// shard and count are the open-loop shard. A slot that runs no
	// open-loop scenario gets slot of workers, which also partitions data.
	shard uint32
	count uint32
	// vuShard and vuCount split the users of the closed-loop scenarios.
	// vuCount is zero when the slot runs none.
	vuShard uint32
	vuCount uint32
	// dataShard and dataCount split the plan's data rows over the whole
	// fleet: the slot index and the number of slots.
	dataShard uint32
	dataCount uint32
}

// assignSlots builds one binding per worker slot. Closed-loop (vus)
// scenarios run on every slot, each slot taking its share of their users;
// open-loop scenarios go to slots by AssignWeighted on their weights alone.
// closed and weights are indexed by scenario and must be the same length.
func assignSlots(workers int, closed []bool, weights []float64) ([]slotBinding, error) {
	if workers < 1 || len(closed) < 1 || len(closed) != len(weights) {
		return nil, fmt.Errorf("controller: workers and scenarios must be positive")
	}
	var open, vus []uint32
	var openWeights []float64
	for i, c := range closed {
		if c {
			vus = append(vus, uint32(i))
			continue
		}
		open = append(open, uint32(i))
		openWeights = append(openWeights, weights[i])
	}
	out := make([]slotBinding, workers)
	for slot := range out {
		b := &out[slot]
		b.shard, b.count = uint32(slot), uint32(workers)
		b.dataShard, b.dataCount = uint32(slot), uint32(workers)
		if len(vus) > 0 {
			b.vuShard, b.vuCount = uint32(slot), uint32(workers)
			b.scenarios = append(b.scenarios, vus...)
		}
	}
	if len(open) > 0 {
		asg, err := AssignWeighted(workers, openWeights)
		if err != nil {
			return nil, err
		}
		for _, a := range asg {
			b := &out[a.WorkerSlot]
			b.scenarios = append(b.scenarios, open[a.ScenarioIndex])
			b.shard, b.count = a.ShardID, a.ShardCount
		}
	}
	for slot := range out {
		b := &out[slot]
		slices.Sort(b.scenarios)
		b.scenario = primaryScenario(b.scenarios, closed)
	}
	return out, nil
}

// primaryScenario is the first open-loop scenario in scenarios, or the
// first scenario when all are closed-loop.
func primaryScenario(scenarios []uint32, closed []bool) uint32 {
	for _, sc := range scenarios {
		if !closed[sc] {
			return sc
		}
	}
	if len(scenarios) > 0 {
		return scenarios[0]
	}
	return 0
}

// planSlots is assignSlots for plan's scenarios, with open-loop scenarios
// weighted by the arrivals they schedule over window. A plan with no
// scenarios counts as one open-loop scenario.
func planSlots(workers int, plan *planv0.Plan, window time.Duration) ([]slotBinding, error) {
	closed := closedLoop(plan)
	weights := scenarioWeights(plan, window)
	if len(closed) == 0 {
		closed, weights = []bool{false}, []float64{0}
	}
	return assignSlots(workers, closed, weights)
}

// closedLoop reports, per scenario, whether it is a closed-loop (vus)
// workload.
func closedLoop(plan *planv0.Plan) []bool {
	scs := plan.GetScenarios()
	out := make([]bool, len(scs))
	for i, sc := range scs {
		_, ok, _ := scheduler.ParseVUs(sc.GetWorkloadModel())
		out[i] = ok
	}
	return out
}

// scenarioWeights is each scenario's expected load over window: the
// arrivals its open-loop profile schedules, or for a closed-loop (vus)
// scenario its users times the window in seconds, as if each user ran one
// journey a second. It is a heuristic for sharing workers out; it does not
// change what any scenario sends.
func scenarioWeights(plan *planv0.Plan, window time.Duration) []float64 {
	scs := plan.GetScenarios()
	out := make([]float64, len(scs))
	for i, sc := range scs {
		if v, ok, _ := scheduler.ParseVUs(sc.GetWorkloadModel()); ok {
			out[i] = float64(v.Users) * window.Seconds()
			continue
		}
		total, _, err := scheduler.ExpectedArrivals(plan, window, []uint32{uint32(i)})
		if err != nil {
			continue
		}
		out[i] = float64(total)
	}
	return out
}
