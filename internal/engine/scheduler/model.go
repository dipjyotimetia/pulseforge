package scheduler

import (
	"fmt"
	"math"
	"math/bits"
	"slices"
	"strconv"
	"strings"
	"time"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
)

type policy uint8

const (
	polDrop policy = iota
	polQueue
	polAbort
)

type modelKind uint8

const (
	modelConstant modelKind = iota
	modelPoisson
	modelRamp
	modelClosed
	modelStages
	modelVUs
)

// model is a parsed workload. Rates already include the weight suffix.
type model struct {
	kind   modelKind
	rate   float64 // constant and poisson, per second
	a, b   float64 // ramp endpoints, per second
	closed uint64
	prof   profile
}

// generator is one scenario cursor. next walks arrival indexes in order and
// yields only this shard's arrivals. Ramp state advances for every index,
// including ones another shard owns, so an index keeps the same intended
// time on every shard. A sharded Poisson scenario is the exception
// (ADR-029): each shard draws its own Poisson stream at rate/ShardCount,
// seeded from (seed, scenario, shard), and numbers its arrivals
// local*ShardCount+shard, so a worker's cost is O(its own arrivals). The
// superposition of the shard streams is a Poisson stream at the full rate.
type generator struct {
	scenario   uint32
	pol        policy
	shardID    uint32
	shardCount uint32
	start      int64
	end        int64
	endOpen    bool
	skipBefore int64

	index   uint64
	limit   uint64
	stopped bool
	// perShard marks a sharded Poisson scenario: index and limit count
	// this shard's own arrivals, not global indexes.
	perShard bool
	// blocks, when set, draws a sharded Poisson stream in fixed time
	// blocks, each reseeded from (seed, scenario, shard, block), so a late
	// joiner seeks to its block in O(1) (see nextBlock).
	blocks *poissonBlocks

	kind    modelKind
	rate    float64
	state   uint64
	prev    int64
	a, b    float64
	denom   float64
	think   int64
	ceiling uint32
	prof    profile
	// firstDone is set once shard 0's arrival at the start was yielded in
	// block mode.
	firstDone bool
}

func compile(plan *planv0.Plan, cfg Config) ([]*generator, error) {
	if plan == nil {
		return nil, fmt.Errorf("scheduler: nil plan")
	}
	if cfg.Think < 0 {
		return nil, fmt.Errorf("scheduler: negative think")
	}
	gens := make([]*generator, 0, len(plan.Scenarios))
	for i, sc := range plan.Scenarios {
		if sc == nil {
			return nil, fmt.Errorf("scheduler: nil scenario %d", i)
		}
		m, err := parseWorkload(sc.GetWorkloadModel())
		if err != nil {
			return nil, err
		}
		pol, err := parsePolicy(sc.GetOverloadPolicy())
		if err != nil {
			return nil, err
		}
		// With a known window, a ramp moves its rate from A to B over that
		// window, the way a stage does. Without one (simulations that only
		// bound arrivals) it keeps the per-arrival ramp over MaxArrivals.
		if m.kind == modelRamp && cfg.EndMono > cfg.StartMono {
			m = rampOverWindow(m, cfg.EndMono-cfg.StartMono)
		}
		limit := cfg.MaxArrivals
		if m.kind == modelClosed && m.closed < limit {
			limit = m.closed
		}
		if m.kind == modelStages && m.prof.count() < limit {
			limit = m.prof.count()
		}
		// Closed-loop users are driven by the runner, not by arrivals.
		if m.kind == modelVUs {
			limit = 0
		}
		if scenarioExcluded(cfg, uint32(i)) {
			limit = 0
		}
		denom := uint64(1)
		if cfg.MaxArrivals > 1 {
			denom = cfg.MaxArrivals - 1
		}
		rate := m.rate
		state := deriveState(cfg.Seed, uint32(i))
		perShard := m.kind == modelPoisson && cfg.ShardCount > 1
		var blocks *poissonBlocks
		if perShard {
			var unbound bool
			rate, state, limit, unbound = shardPoisson(m.rate, cfg, uint32(i), limit)
			if unbound {
				blocks = newPoissonBlocks(rate, state, cfg)
			}
		}
		gens = append(gens, &generator{
			blocks:     blocks,
			scenario:   uint32(i),
			pol:        pol,
			shardID:    cfg.ShardID,
			shardCount: cfg.ShardCount,
			start:      cfg.StartMono,
			skipBefore: cfg.SkipBeforeMono,
			end:        cfg.EndMono,
			endOpen:    cfg.EndMono > cfg.StartMono,
			limit:      limit,
			kind:       m.kind,
			rate:       rate,
			state:      state,
			perShard:   perShard,
			a:          m.a,
			b:          m.b,
			denom:      float64(denom),
			think:      int64(cfg.Think),
			ceiling:    sc.GetInFlightCeiling(),
			prof:       m.prof,
		})
	}
	return gens, nil
}

func scenarioExcluded(cfg Config, index uint32) bool {
	if len(cfg.OnlyScenarios) == 0 {
		return false
	}
	return !slices.Contains(cfg.OnlyScenarios, index)
}

func parsePolicy(s string) (policy, error) {
	switch s {
	case "Drop":
		return polDrop, nil
	case "Queue":
		return polQueue, nil
	case "Abort":
		return polAbort, nil
	default:
		return 0, fmt.Errorf("scheduler: unknown overload policy %q", s)
	}
}

func parseWorkload(raw string) (model, error) {
	raw, _, _, gerr := splitGraceful(raw)
	if gerr != nil {
		return model{}, gerr
	}
	if _, ok, err := ParseVUs(raw); ok {
		if err != nil {
			return model{}, err
		}
		return model{kind: modelVUs}, nil
	}
	body, weight, err := splitWeight(raw)
	if err != nil {
		return model{}, err
	}
	switch {
	case strings.HasPrefix(body, "constant:"):
		rate, err := parsePerSecond(body, "constant:")
		if err != nil {
			return model{}, err
		}
		rate *= weight
		if _, err := gapFromRate(rate); err != nil {
			return model{}, err
		}
		return model{kind: modelConstant, rate: rate}, nil
	case strings.HasPrefix(body, "poisson:"):
		rate, err := parsePerSecond(body, "poisson:")
		if err != nil {
			return model{}, err
		}
		rate *= weight
		if _, err := gapFromRate(rate); err != nil {
			return model{}, err
		}
		return model{kind: modelPoisson, rate: rate}, nil
	case strings.HasPrefix(body, "ramp:"):
		a, b, err := parseRamp(body)
		if err != nil {
			return model{}, err
		}
		a *= weight
		b *= weight
		if _, err := gapFromRate(a); err != nil {
			return model{}, err
		}
		if _, err := gapFromRate(b); err != nil {
			return model{}, err
		}
		return model{kind: modelRamp, a: a, b: b}, nil
	case strings.HasPrefix(body, "stages:"):
		p, err := parseStages(body)
		if err != nil {
			return model{}, err
		}
		return model{kind: modelStages, prof: p.scaled(weight)}, nil
	case strings.HasPrefix(body, "closed:"):
		// closed:N is a fixed batch of N arrivals, all intended at the
		// start (or spaced by Config.Think): a burst at t=0, not a closed
		// loop. Closed-loop users are vus:N. compiler.Warnings flags it.
		n, err := strconv.ParseUint(strings.TrimPrefix(body, "closed:"), 10, 64)
		if err != nil {
			return model{}, fmt.Errorf("scheduler: unknown workload model %q", raw)
		}
		return model{kind: modelClosed, closed: n}, nil
	default:
		return model{}, fmt.Errorf("scheduler: unknown workload model %q", raw)
	}
}

// rampOverWindow turns ramp:A-B/s into a one-stage profile that moves the
// rate linearly from A to B over window nanoseconds.
func rampOverWindow(m model, window int64) model {
	p := profile{stages: []stage{{dur: window, r0: m.a, r1: m.b}}}
	p.total = (m.a + m.b) / 2 * float64(window) / 1e9
	return model{kind: modelStages, prof: p}
}

// ExpectedArrivals is how many arrivals the plan's open-loop scenarios
// schedule over a window, scenario by scenario: the arrival budget a run
// needs so that no scenario is cut short. Closed-loop (vus) scenarios
// schedule no arrivals. Poisson gets six standard deviations of headroom.
// only, when non-empty, limits the count to those scenario indexes.
func ExpectedArrivals(plan *planv0.Plan, window time.Duration, only []uint32) (total, maxPerScenario uint64, err error) {
	if plan == nil || window <= 0 {
		return 0, 0, nil
	}
	sec := window.Seconds()
	for i, sc := range plan.GetScenarios() {
		if sc == nil || scenarioExcluded(Config{OnlyScenarios: only}, uint32(i)) {
			continue
		}
		m, perr := parseWorkload(sc.GetWorkloadModel())
		if perr != nil {
			return 0, 0, perr
		}
		var n float64
		switch m.kind {
		case modelConstant:
			n = math.Floor(sec*m.rate) + 1
		case modelPoisson:
			mean := sec * m.rate
			n = math.Ceil(mean+6*math.Sqrt(mean)) + 1
		case modelRamp:
			n = math.Ceil((m.a+m.b)/2*sec) + 1
		case modelStages:
			// Only the arrivals inside the window: a profile longer than
			// the hard end is cut there. Arrival k is intended where the
			// integral reaches k, so those at or before the window end
			// are indexes 0..ceil(N(window)), the same +1 convention as
			// constant and ramp. A profile shorter than the window yields
			// all count() arrivals.
			c := float64(m.prof.count())
			n = min(math.Ceil(m.prof.arrivalsBy(int64(window))-1e-9)+1, c)
		case modelClosed:
			n = float64(m.closed)
		}
		if n > float64(math.MaxUint64/4) {
			n = float64(math.MaxUint64 / 4)
		}
		u := uint64(n)
		total += u
		if u > maxPerScenario {
			maxPerScenario = u
		}
	}
	return total, maxPerScenario, nil
}

// splitWeight peels an optional ",weight=W" suffix. Missing weight is 1.
// Weight multiplies constant, Poisson, and ramp rates.
func splitWeight(s string) (string, float64, error) {
	const mark = ",weight="
	before, after, ok := strings.Cut(s, mark)
	if !ok {
		return s, 1, nil
	}
	rest := after
	if rest == "" || strings.Contains(rest, ",") {
		return "", 0, fmt.Errorf("scheduler: unknown workload model %q", s)
	}
	w, err := strconv.ParseFloat(rest, 64)
	if err != nil || !(w > 0) || math.IsNaN(w) || math.IsInf(w, 0) {
		return "", 0, fmt.Errorf("scheduler: invalid weight in %q", s)
	}
	return before, w, nil
}

func parsePerSecond(body, prefix string) (float64, error) {
	if !strings.HasPrefix(body, prefix) || !strings.HasSuffix(body, "/s") {
		return 0, fmt.Errorf("scheduler: unknown workload model %q", body)
	}
	num := body[len(prefix) : len(body)-len("/s")]
	v, err := strconv.ParseFloat(num, 64)
	if err != nil || !(v > 0) || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, fmt.Errorf("scheduler: unknown workload model %q", body)
	}
	return v, nil
}

func parseRamp(body string) (float64, float64, error) {
	if !strings.HasPrefix(body, "ramp:") || !strings.HasSuffix(body, "/s") {
		return 0, 0, fmt.Errorf("scheduler: unknown workload model %q", body)
	}
	mid := body[len("ramp:") : len(body)-len("/s")]
	aStr, bStr, ok := strings.Cut(mid, "-")
	if !ok || aStr == "" || bStr == "" {
		return 0, 0, fmt.Errorf("scheduler: unknown workload model %q", body)
	}
	a, errA := strconv.ParseFloat(aStr, 64)
	b, errB := strconv.ParseFloat(bStr, 64)
	if errA != nil || errB != nil || !(a > 0) || !(b > 0) || math.IsNaN(a) || math.IsNaN(b) {
		return 0, 0, fmt.Errorf("scheduler: unknown workload model %q", body)
	}
	return a, b, nil
}

// satAdd adds two non-negative times, stopping at MaxInt64 instead of
// wrapping negative.
func satAdd(a, b int64) int64 {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}

// gapFromRate is max(1, 1e9/rate) nanoseconds. Integer rates use truncating
// integer division so 100/s, 10_000/s, and 50_000/s land on exact gaps.
func gapFromRate(rate float64) (int64, error) {
	if !(rate > 0) || math.IsNaN(rate) || math.IsInf(rate, 0) {
		return 0, fmt.Errorf("scheduler: non-positive rate")
	}
	if rate == math.Trunc(rate) && rate <= float64(math.MaxInt64) {
		g := max(int64(1_000_000_000)/int64(rate), 1)
		return g, nil
	}
	ns := 1e9 / rate
	if ns >= float64(math.MaxInt64) {
		return math.MaxInt64, nil
	}
	g := max(int64(ns), 1)
	return g, nil
}

// constantOffset is floor(idx*1e9/rate) nanoseconds, computed from the index
// so a gap that 1e9/rate does not divide exactly does not accumulate drift.
// Rates above 1e9/s keep the 1 ns minimum gap. The result saturates at
// MaxInt64: a saturated time is past any end, so the arrival is never due.
func constantOffset(idx uint64, rate float64) int64 {
	if rate > 1e9 {
		return int64(min(idx, math.MaxInt64))
	}
	if rate == math.Trunc(rate) {
		r := uint64(rate)
		hi, lo := bits.Mul64(idx, 1_000_000_000)
		if hi >= r {
			return math.MaxInt64
		}
		q, _ := bits.Div64(hi, lo, r)
		return int64(min(q, math.MaxInt64))
	}
	f := math.Floor(float64(idx) * 1e9 / rate)
	if f >= float64(math.MaxInt64) {
		return math.MaxInt64
	}
	return int64(f)
}

// deriveState mixes the run seed with the scenario index. Shard id is not
// part of the mix: index i has one intended time, and shards only filter.
// shardPoisson sets up shard cfg.ShardID's own Poisson stream for a
// scenario at fleet rate: its rate is rate/ShardCount, its state is seeded
// from (seed, scenario, shard), and its limit counts its own arrivals.
//
// The limit is the shard's share of the fleet limit. When the fleet limit
// already covers the fleet's six-sigma Poisson headroom over a known
// window (the default budget, which ExpectedArrivals sizes that way), the
// share is raised to the shard's own six-sigma headroom: a share of the
// fleet's headroom is only 6/sqrt(ShardCount) of a shard's standard
// deviation, which would cut a shard short silently. A smaller, explicit
// cap is split exactly, so the fleet never exceeds it.
//
// unbound reports that the window is known and the limit covers the
// shard's own six-sigma headroom, so the budget does not shape the
// stream and it may be drawn in time blocks (newPoissonBlocks).
func shardPoisson(rate float64, cfg Config, scenario uint32, limit uint64) (float64, uint64, uint64, bool) {
	n := cfg.ShardCount
	local := ShardOwned(limit, cfg.ShardID, n)
	unbound := false
	if cfg.EndMono > cfg.StartMono {
		sec := float64(cfg.EndMono-cfg.StartMono) / 1e9
		fleet := sec * rate
		need := math.Ceil(fleet+6*math.Sqrt(fleet)) + 1
		mean := fleet / float64(n)
		own := math.Ceil(mean+6*math.Sqrt(mean)) + 1
		if float64(limit) >= need && own > float64(local) && own < float64(math.MaxUint64/uint64(n)) {
			local = uint64(own)
		}
		unbound = float64(local) >= own
	}
	// local*n+shard must not wrap.
	if most := (math.MaxUint64 - uint64(cfg.ShardID)) / uint64(n); local > most {
		local = most
	}
	return rate / float64(n), deriveShardState(cfg.Seed, scenario, cfg.ShardID), local, unbound
}

// Time blocks of a sharded Poisson stream (ADR-029 addendum). A Poisson
// process restricted to disjoint intervals is independent Poisson
// processes on them, and the process is memoryless, so drawing each block
// [k*B, (k+1)*B) from its own seed, restarting at the block's start and
// discarding the gap that overshoots its end, is again a Poisson process
// at the same rate. A late joiner (SkipBeforeMono) then starts at its
// block in O(1) instead of drawing every arrival of the stream since the
// start, and walks at most one block's arrivals before its first own.
//
// Indexes stay unique across the fleet: block k's j-th arrival is local
// arrival k*slots+j, index local*ShardCount+shard. slots is a power of two
// at least the block's mean plus 40 standard deviations plus 64, so a
// block never has that many arrivals in practice. The indexes therefore
// have gaps between blocks; the sequence tracker follows the dense
// position (Arrival.seq) instead.
//
// Blocks are used only when the shard's limit does not bind
// (shardPoisson's unbound): the arrival budget counts the stream's own
// arrivals, which a joiner that skipped blocks cannot count. A replacement
// counts the blocks it skipped at their mean. An explicit --max-arrivals
// below the need keeps the walked stream.
type poissonBlocks struct {
	base  uint64 // the shard's stream state; each block mixes its number in
	span  int64  // block length, ns
	slots uint64 // index room per block
	// cursor: the current block, its arrivals so far, and its end.
	block    uint64
	inBlock  uint64
	blockEnd int64
	started  bool
	// walked counts the stream's arrivals so far, skipped ones included,
	// for the limit and the dense sequence.
	walked uint64
	// mean is the shard's arrivals per block.
	mean float64
}

// poissonBlockMean is the mean arrivals per block a shard aims for.
const poissonBlockMean = 1024

// newPoissonBlocks sizes the blocks for a shard's rate (per second) and
// window, or returns nil when the indexes could not fit.
func newPoissonBlocks(rate float64, state uint64, cfg Config) *poissonBlocks {
	if !(rate > 0) || cfg.EndMono <= cfg.StartMono {
		return nil
	}
	span := math.Ceil(poissonBlockMean / rate * 1e9)
	span = min(max(span, float64(time.Millisecond)), float64(time.Minute))
	mean := rate * span / 1e9
	room := mean + 40*math.Sqrt(mean) + 64
	slots := uint64(1)
	for float64(slots) < room {
		slots <<= 1
	}
	blocks := uint64((cfg.EndMono-cfg.StartMono)/int64(span)) + 2
	n := uint64(max(cfg.ShardCount, 1))
	if blocks > math.MaxUint64/slots/n/2 {
		return nil
	}
	b := &poissonBlocks{base: state, span: int64(span), slots: slots, mean: mean}
	if cfg.SkipBeforeMono > cfg.StartMono {
		// Seek: start at the block that holds SkipBeforeMono, and count
		// the blocks before it at their mean.
		b.block = uint64((cfg.SkipBeforeMono - cfg.StartMono) / int64(span))
		b.walked = uint64(float64(b.block) * mean)
	}
	return b
}

// blockState seeds block k of a shard's stream.
func blockState(base, k uint64) uint64 {
	z := base ^ ((k + 1) * 0xc2b2ae3d27d4eb4f)
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

// nextBlock yields the next arrival of a sharded Poisson stream drawn in
// time blocks. Shard 0's first arrival is at the start, as in nextOwn;
// every other arrival follows an exponential gap within its block.
func (g *generator) nextBlock() (Arrival, bool) {
	b := g.blocks
	n := uint64(g.shardCount)
	for b.walked < g.limit {
		if !b.started {
			from := satAdd(g.start, int64(b.block)*b.span)
			if g.endOpen && from >= g.end {
				break
			}
			g.state = blockState(b.base, b.block)
			g.prev = from
			b.blockEnd = satAdd(from, b.span)
			b.inBlock = 0
			b.started = true
		}
		var intended int64
		if b.block == 0 && b.inBlock == 0 && g.shardID == 0 && !g.firstDone {
			intended = g.start
			g.firstDone = true
		} else {
			t := satAdd(g.prev, poissonGap(&g.state, g.rate))
			if t >= b.blockEnd && !(g.endOpen && b.blockEnd >= g.end) {
				// Memoryless: the next block starts afresh at its own
				// start; this overshooting gap is discarded. In the block
				// that holds the end, t is the arrival past the end.
				b.block++
				b.started = false
				continue
			}
			g.prev = t
			intended = t
		}
		local := b.block*b.slots + b.inBlock
		pos := b.walked
		b.inBlock++
		b.walked++
		past := g.endOpen && intended >= g.end
		if past {
			g.stopped = true
		}
		if !past && intended < g.skipBefore {
			continue
		}
		return Arrival{Scenario: g.scenario, Index: local*n + uint64(g.shardID), IntendedMono: intended, seq: pos*n + uint64(g.shardID) + 1}, true
	}
	g.stopped = true
	return Arrival{}, false
}

// deriveShardState seeds a shard's own Poisson stream. It mixes the shard
// into the scenario state, so streams of different shards are independent
// splitmix64 sequences.
func deriveShardState(seed uint64, scenario, shard uint32) uint64 {
	z := deriveState(seed, scenario) ^ (uint64(shard+1) * 0xd1b54a32d192ed03)
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func deriveState(seed uint64, scenario uint32) uint64 {
	z := seed ^ (uint64(scenario+1) * 0x9e3779b97f4a7c15)
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

// nextU is one splitmix64 draw mapped onto (0, 1]. The +1 keeps Log finite
// when the 53-bit mantissa is zero; U == 1 is the other endpoint.
func nextU(state *uint64) float64 {
	*state += 0x9e3779b97f4a7c15
	z := *state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	z ^= z >> 31
	return (float64(z>>11) + 1) / 9007199254740992 // 2^53
}

// stateless reports whether intend(idx) depends on idx alone, so indexes
// may be skipped without calling it.
func (g *generator) stateless() bool {
	return g.kind == modelConstant || g.kind == modelStages
}

// nextOnShard is the first index after idx that this shard owns.
func (g *generator) nextOnShard(idx uint64) uint64 {
	n := uint64(g.shardCount)
	want := uint64(g.shardID)
	next := idx - idx%n + want
	if next <= idx {
		next += n
	}
	if next < idx { // wrapped
		return math.MaxUint64
	}
	return next
}

func (g *generator) onShard(index uint64) bool {
	if g.shardCount <= 1 {
		return true
	}
	return uint32(index%uint64(g.shardCount)) == g.shardID
}

// intend returns the intended monotonic time of index. Callers must invoke
// it once per index, in order. Poisson gaps are max(1, int64(-log(U)/rate*1e9))
// and accumulate. Ramp rate(i) = A + (B-A)*i/max(MaxArrivals-1, 1); the gap
// after arrival i uses that rate, so intended times are non-decreasing.
func (g *generator) intend(idx uint64) int64 {
	switch g.kind {
	case modelConstant:
		return satAdd(g.start, constantOffset(idx, g.rate))
	case modelPoisson:
		if idx == 0 {
			g.prev = g.start
			return g.start
		}
		g.prev = satAdd(g.prev, poissonGap(&g.state, g.rate))
		return g.prev
	case modelStages:
		return g.start + g.prof.offset(idx)
	case modelRamp:
		if idx == 0 {
			g.prev = g.start
			return g.start
		}
		rate := g.a + (g.b-g.a)*float64(idx-1)/g.denom
		gap, err := gapFromRate(rate)
		if err != nil {
			gap = 1
		}
		g.prev = satAdd(g.prev, gap)
		return g.prev
	default:
		if g.think == 0 {
			return g.start
		}
		return g.start + int64(idx)*g.think
	}
}

// next yields the next shard-local arrival. When an index falls at or
// beyond EndMono, that one arrival is returned and the scenario stops.
func (g *generator) next() (Arrival, bool) {
	if g.stopped {
		return Arrival{}, false
	}
	if g.blocks != nil {
		return g.nextBlock()
	}
	if g.perShard {
		return g.nextOwn()
	}
	for g.index < g.limit {
		idx := g.index
		// Constant and stages times are a pure function of the index, so
		// another shard's indexes are skipped in one step. Walking each
		// one cost every worker O(fleet arrivals), not O(its own).
		if g.stateless() && !g.onShard(idx) {
			g.index = g.nextOnShard(idx)
			continue
		}
		intended := g.intend(idx)
		g.index++
		past := g.endOpen && intended >= g.end
		if past {
			g.stopped = true
		}
		if !past && intended < g.skipBefore {
			continue
		}
		if !g.onShard(idx) {
			if past {
				return Arrival{}, false
			}
			continue
		}
		return Arrival{Scenario: g.scenario, Index: idx, IntendedMono: intended}, true
	}
	g.stopped = true
	return Arrival{}, false
}

// nextOwn yields the next arrival of a shard's own Poisson stream. Local
// arrival 0 of shard 0 is at the start, as in an unsharded run; every
// other arrival, and the first of the other shards, follows an
// exponential gap, so the shards together do not burst at the start.
func (g *generator) nextOwn() (Arrival, bool) {
	n := uint64(g.shardCount)
	for g.index < g.limit {
		local := g.index
		var intended int64
		if local == 0 && g.shardID == 0 {
			g.prev = g.start
			intended = g.start
		} else {
			if local == 0 {
				g.prev = g.start
			}
			g.prev = satAdd(g.prev, poissonGap(&g.state, g.rate))
			intended = g.prev
		}
		g.index++
		past := g.endOpen && intended >= g.end
		if past {
			g.stopped = true
		}
		if !past && intended < g.skipBefore {
			continue
		}
		return Arrival{Scenario: g.scenario, Index: local*n + uint64(g.shardID), IntendedMono: intended}, true
	}
	g.stopped = true
	return Arrival{}, false
}

// poissonGap is one exponential gap in nanoseconds at rate per second,
// at least 1.
func poissonGap(state *uint64, rate float64) int64 {
	u := nextU(state)
	raw := -math.Log(u) / rate * 1e9
	var gap int64
	if raw >= float64(math.MaxInt64) {
		gap = math.MaxInt64
	} else {
		gap = int64(raw)
	}
	if gap < 1 {
		gap = 1
	}
	return gap
}

// merger is a k-way merge of scenario cursors, ordered by intended time,
// then scenario index, then arrival index.
type merger struct {
	one *generator
	h   []hnode
}

type hnode struct {
	g   *generator
	arr Arrival
}

func newMerger(gens []*generator) *merger {
	m := &merger{}
	if len(gens) == 1 {
		m.one = gens[0]
		return m
	}
	m.h = make([]hnode, 0, len(gens))
	for _, g := range gens {
		arr, ok := g.next()
		if ok {
			m.h = append(m.h, hnode{g: g, arr: arr})
		}
	}
	for i := len(m.h)/2 - 1; i >= 0; i-- {
		m.siftDown(i)
	}
	return m
}

func before(a, b Arrival) bool {
	if a.IntendedMono != b.IntendedMono {
		return a.IntendedMono < b.IntendedMono
	}
	if a.Scenario != b.Scenario {
		return a.Scenario < b.Scenario
	}
	return a.Index < b.Index
}

func (m *merger) pop() (Arrival, bool) {
	if m.one != nil {
		return m.one.next()
	}
	n := len(m.h)
	if n == 0 {
		return Arrival{}, false
	}
	out := m.h[0].arr
	if arr, ok := m.h[0].g.next(); ok {
		m.h[0].arr = arr
	} else {
		m.h[0] = m.h[n-1]
		m.h = m.h[:n-1]
	}
	if len(m.h) > 0 {
		m.siftDown(0)
	}
	return out, true
}

func (m *merger) siftDown(i int) {
	h := m.h
	for {
		left := i*2 + 1
		if left >= len(h) {
			return
		}
		best := left
		right := left + 1
		if right < len(h) && before(h[right].arr, h[left].arr) {
			best = right
		}
		if !before(h[best].arr, h[i].arr) {
			return
		}
		h[i], h[best] = h[best], h[i]
		i = best
	}
}

// seqTracker checks that each scenario produces each of its shard indexes
// once. Memory is one word per scenario.
type seqTracker struct {
	next      []uint64
	stride    uint64
	duplicate uint64
	missing   uint64
	// skipping is set for a late joiner (SkipBeforeMono): the generator
	// silently skips the indexes already due, and since intended times
	// never decrease with the index they are a prefix. The first index a
	// scenario produces then starts its sequence instead of counting the
	// skipped prefix as missing.
	skipping bool
	seen     []bool
}

func newSeqTracker(n int, cfg Config) *seqTracker {
	tr := &seqTracker{next: make([]uint64, n), stride: 1}
	if cfg.SkipBeforeMono > 0 {
		tr.skipping = true
		tr.seen = make([]bool, n)
	}
	var start uint64
	if cfg.ShardCount > 1 {
		tr.stride = uint64(cfg.ShardCount)
		start = uint64(cfg.ShardID)
	}
	for i := range tr.next {
		tr.next[i] = start
	}
	return tr
}

func (t *seqTracker) observe(scenario uint32, index uint64) {
	if t == nil || int(scenario) >= len(t.next) {
		return
	}
	next := t.next[scenario]
	if t.skipping && !t.seen[scenario] {
		t.seen[scenario] = true
		if index > next && (index-next)%t.stride == 0 {
			next = index
		}
	}
	if index == next {
		t.next[scenario] = next + t.stride
		return
	}
	if index > next && (index-next)%t.stride == 0 {
		t.missing += (index - next) / t.stride
		t.next[scenario] = index + t.stride
		return
	}
	t.duplicate++
}
