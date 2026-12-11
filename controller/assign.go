package controller

import (
	"fmt"
	"math"
	"sort"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/engine/scheduler"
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
		sort.SliceStable(order, func(a, b int) bool { return w[order[a]] > w[order[b]] })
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
	sort.SliceStable(rems, func(a, b int) bool { return rems[a].frac > rems[b].frac })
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
