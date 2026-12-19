// Package scheduler generates intended arrivals for one shard and admits
// them to per-executor queues under Drop, Queue, and Abort.
//
// Account and Simulate are discrete-event: nothing waits on a clock.
// Run is the timing thread. It sleeps until each arrival is due, then
// applies the same admission rules. A non-stall dispatch has zero service
// time and does not occupy a queue slot. A stall wedges a slot until the
// run ends.
package scheduler

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
)

// Cause is why an arrival was not dispatched.
type Cause string

const (
	CauseQueueFull       Cause = "queue_full"
	CauseDropPolicy      Cause = "drop_policy"
	CausePastEnd         Cause = "past_end"
	CauseExecutorStalled Cause = "executor_stalled"
	CauseInFlightCeiling Cause = "in_flight_ceiling"
	// CauseQueueBlocked is an arrival intended inside the window that was
	// still waiting for a free executor (Queue policy) when the window
	// closed. Unlike CausePastEnd it was due, so it is scheduled and missed.
	CauseQueueBlocked Cause = "queue_blocked"
	// CausePaused is an arrival whose intended time fell inside a pause
	// window. It was never offered, so it belongs in no objective or
	// validity denominator.
	CausePaused Cause = "paused"
)

// Arrival is one generated visit, addressed by its original index.
type Arrival struct {
	Scenario     uint32
	Index        uint64
	IntendedMono int64
	// seq, when not zero, is one more than the arrival's position in its
	// shard's dense sequence, for the sequence tracker, where Index is not
	// dense (a sharded Poisson stream in time blocks, ADR-029). Zero:
	// Index is the sequence position.
	seq uint64
}

// trackIndex is the index the sequence tracker checks.
func (a Arrival) trackIndex() uint64 {
	if a.seq != 0 {
		return a.seq - 1
	}
	return a.Index
}

// Miss is an arrival rejected by an overload rule or the end bound.
type Miss struct {
	Arrival Arrival
	Cause   Cause
}

// Dispatch is an arrival handed to an executor.
// Done releases the queue slot and in-flight count taken for a live dispatch.
// Account and Simulate dispatches do not hold a slot.
type Dispatch struct {
	Arrival  Arrival
	Executor int
	done     func()
}

// Done releases the executor slot. It is safe to call more than once.
func (d Dispatch) Done() {
	if d.done != nil {
		d.done()
	}
}

// Config bounds one shard of a run. ShardCount of 0 or 1 disables
// partitioning. QueueCap and ExecutorCount fall back to 1024 and 1 when
// they are not positive.
type Config struct {
	Seed       uint64
	ShardID    uint32
	ShardCount uint32
	QueueCap   int
	StartMono  int64
	EndMono    int64
	// SkipBeforeMono, when set, drops arrivals intended before it without
	// counting them: a late joiner's share of the run that had already
	// passed when it started. They are neither scheduled nor missed.
	SkipBeforeMono int64
	ExecutorCount  int
	MaxArrivals    uint64
	Think          time.Duration
	// OnlyScenarios, when non-empty, generates arrivals only for those
	// scenario indexes. Other scenarios stay in the generator table with a
	// zero limit so scenario indexes still address gens[i].
	OnlyScenarios []uint32
	// BeforeWait runs before the timing thread sleeps for the next arrival.
	BeforeWait func(ctx context.Context) error
	// Paused reports whether load is paused. While it reports true the timing
	// thread holds, and every arrival intended inside the pause window is
	// skipped with CausePaused instead of being fired late in a burst.
	// The end bound does not move: a pause spends run time.
	Paused func() bool
	// OnMiss, when set, receives every miss on the timing thread as it
	// happens, and Run keeps none: a long overloaded run would otherwise
	// hold one Miss per dropped arrival until the end. Run then returns a
	// nil slice.
	OnMiss func(Miss)
	// OnCeilingWait, when set, is called once for each arrival that had to
	// wait for its scenario's in-flight ceiling under the Queue policy
	// before it was dispatched. The arrival is sent late, not dropped, so
	// it is not a miss, but the run did not hold the designed rate.
	OnCeilingWait func(Arrival)
}

// Accounting is the admission tally. Missed counts causes that occurred.
// Duplicate and MissingIndex stay zero when every index is produced once.
type Accounting struct {
	Dispatched   uint64
	Missed       map[Cause]uint64
	Duplicate    uint64
	MissingIndex uint64
	Abort        bool
	// CeilingHits counts arrivals that met the in-flight ceiling, whatever
	// the policy did with them.
	CeilingHits uint64
}

// Account applies overload policy to the plan. It runs in O(arrivals) time
// and O(scenarios) memory and does not retain the arrival list. A nil stall
// never stalls. Abort is set and the triggering arrival is not counted.
func Account(plan *planv0.Plan, cfg Config, stall func(executor int, index uint64) bool) (Accounting, error) {
	d, err := newDriver(plan, cfg, stall, false, false)
	if err != nil {
		return Accounting{}, err
	}
	if err := d.loop(context.Background(), nil); err != nil {
		return Accounting{}, err
	}
	return d.accounting(), nil
}

// Simulate returns the dispatch and miss sequences Account would tally.
// Two calls with the same plan, config, and stall agree arrival for arrival.
func Simulate(plan *planv0.Plan, cfg Config, stall func(executor int, index uint64) bool) ([]Dispatch, []Miss, error) {
	d, err := newDriver(plan, cfg, stall, true, true)
	if err != nil {
		return nil, nil, err
	}
	if err := d.loop(context.Background(), nil); err != nil {
		return nil, nil, err
	}
	return d.dispatches, d.misses, nil
}

// Run drives a clock. Queue policy waits until a live dispatch releases its
// slot, the context is done, or monotonic time reaches EndMono, instead of
// recording CauseQueueFull. onDispatch runs on the timing thread
// before Run continues. A live dispatch holds a queue slot until Done.
// Stall is not part of this entry point.
func Run(ctx context.Context, plan *planv0.Plan, cfg Config, clock port.Clock, onDispatch func(Dispatch)) ([]Miss, error) {
	return run(ctx, plan, cfg, nil, clock, onDispatch)
}

// run is Run with an optional stall hook so tests can wedge a slot.
func run(ctx context.Context, plan *planv0.Plan, cfg Config, stall func(executor int, index uint64) bool, clock port.Clock, onDispatch func(Dispatch)) ([]Miss, error) {
	if ctx == nil {
		return nil, fmt.Errorf("scheduler: nil context")
	}
	if clock == nil {
		return nil, fmt.Errorf("scheduler: nil clock")
	}
	d, err := newDriver(plan, cfg, stall, true, false)
	if err != nil {
		return nil, err
	}
	d.live = true
	d.clock = clock
	d.on = onDispatch
	d.freed = make(chan struct{}, 1)
	if _, virtual := clock.(*port.Virtual); !virtual {
		// The timing thread sleeps through most of each sub-2 ms gap
		// with a precise kernel sleep where the platform has one; pin it
		// to one OS thread so that thread's timer settings hold.
		defer preciseTimingThread()()
	}
	if cfg.OnMiss != nil {
		d.keepMiss = false
	}
	if err := d.loop(ctx, clock); err != nil {
		return d.misses, err
	}
	if d.abort {
		return d.misses, ErrAborted
	}
	return d.misses, nil
}

// ErrAborted is returned by Run when an overload policy stops the run.
var ErrAborted = errors.New("scheduler: overload abort")

// P99 is the nearest-rank 99th percentile: the value at ceil(0.99*n)-1
// after sorting a copy. An empty sample is 0.
func P99(samples []int64) int64 {
	n := len(samples)
	if n == 0 {
		return 0
	}
	ordered := make([]int64, n)
	copy(ordered, samples)
	slices.Sort(ordered)
	idx := max((n*99+99)/100-1, 0)
	if idx >= n {
		idx = n - 1
	}
	return ordered[idx]
}

type driver struct {
	cfg          Config
	gens         []*generator
	merge        *merger
	stall        func(executor int, index uint64) bool
	queued       []int
	inflight     []int
	ceilings     []uint32
	mu           sync.Mutex
	seq          *seqTracker
	dispatched   uint64
	missN        [7]uint64
	abort        bool
	ceilingHit   bool
	ceilingHits  uint64
	keepMiss     bool
	keepDispatch bool
	dispatches   []Dispatch
	misses       []Miss
	live         bool
	clock        port.Clock
	on           func(Dispatch)
	// freed is signalled when a live dispatch releases its slot, so an
	// arrival held by the Queue policy wakes when there may be room. One
	// pending signal is enough: the waiter re-checks the counts.
	freed chan struct{}
	// pauseFrom and pauseTo bound the latest pause window on the mono clock.
	pauseFrom, pauseTo int64
}

func newDriver(plan *planv0.Plan, cfg Config, stall func(executor int, index uint64) bool, keepMiss, keepDispatch bool) (*driver, error) {
	cfg = normalize(cfg)
	gens, err := compile(plan, cfg)
	if err != nil {
		return nil, err
	}
	ceilings := make([]uint32, len(gens))
	for i, g := range gens {
		ceilings[i] = g.ceiling
	}
	return &driver{
		cfg:          cfg,
		gens:         gens,
		merge:        newMerger(gens),
		stall:        stall,
		queued:       make([]int, cfg.ExecutorCount),
		inflight:     make([]int, len(gens)),
		ceilings:     ceilings,
		seq:          newSeqTracker(len(gens), cfg),
		keepMiss:     keepMiss,
		keepDispatch: keepDispatch,
	}, nil
}

func normalize(cfg Config) Config {
	if cfg.QueueCap <= 0 {
		cfg.QueueCap = 1024
	}
	if cfg.ExecutorCount <= 0 {
		cfg.ExecutorCount = 1
	}
	return cfg
}

func (d *driver) loop(ctx context.Context, clock port.Clock) error {
	for {
		if d.live {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		arr, ok := d.merge.pop()
		if !ok {
			return nil
		}
		if d.live {
			if d.cfg.BeforeWait != nil {
				if err := d.cfg.BeforeWait(ctx); err != nil {
					return err
				}
			}
			// An arrival at or past the schedule end is never fired, only
			// counted past_end. Waiting for its intended time could hold
			// the run open long after the end (a slow or Poisson scenario
			// can put it far out), so wait only until the end itself.
			if d.cfg.EndMono > d.cfg.StartMono && arr.IntendedMono >= d.cfg.EndMono {
				if _, err := waitUntil(ctx, clock, d.cfg.EndMono, nil); err != nil {
					return err
				}
				stop, err := d.accept(ctx, arr)
				if err != nil || stop {
					return err
				}
				continue
			}
			skipped := false
			for {
				if err := d.holdWhilePaused(ctx, clock); err != nil {
					return err
				}
				if d.inPause(arr.IntendedMono) {
					d.seq.observe(arr.Scenario, arr.trackIndex())
					d.miss(arr, CausePaused)
					skipped = true
					break
				}
				// A pause that starts while this arrival is being waited
				// for interrupts the wait, so the arrival is not fired
				// mid-pause and the pause window starts when it should.
				interrupted, err := waitUntil(ctx, clock, arr.IntendedMono, d.cfg.Paused)
				if err != nil {
					return err
				}
				if !interrupted {
					break
				}
			}
			if skipped {
				continue
			}
		}
		stop, err := d.accept(ctx, arr)
		if err != nil || stop {
			return err
		}
	}
}

// holdWhilePaused blocks while cfg.Paused reports true and records the
// window it held for. It returns at once when no pause is in force.
func (d *driver) holdWhilePaused(ctx context.Context, clock port.Clock) error {
	if d.cfg.Paused == nil || !d.cfg.Paused() {
		return nil
	}
	from := clock.Mono()
	for d.cfg.Paused() {
		if d.cfg.EndMono > d.cfg.StartMono && clock.Mono() >= d.cfg.EndMono {
			break
		}
		if err := clock.Sleep(ctx, pausePoll); err != nil {
			return err
		}
	}
	d.pauseFrom, d.pauseTo = from, clock.Mono()
	return nil
}

// inPause reports whether intended falls inside the latest pause window.
func (d *driver) inPause(intended int64) bool {
	return d.pauseTo > d.pauseFrom && intended >= d.pauseFrom && intended < d.pauseTo
}

// waitUntil blocks until the clock reaches target. Gaps longer than 2 ms
// sleep until 1 ms before the deadline: a Go timer can wake a millisecond
// late, which would spend the 2 ms scheduler-lag budget on the arrival
// itself. The last slice uses a precise kernel sleep (Linux) to within
// preciseLead of the target and spins the rest. A virtual clock does not move while this
// function reads it, so the whole remainder is applied with Sleep.
func waitUntil(ctx context.Context, clock port.Clock, target int64, paused func() bool) (interrupted bool, err error) {
	_, virtual := clock.(*port.Virtual)
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if paused != nil && paused() {
			return true, nil
		}
		now := clock.Mono()
		if now >= target {
			return false, nil
		}
		delay := target - now
		if virtual || delay > int64(2*time.Millisecond) {
			sleepFor := time.Duration(delay)
			if !virtual {
				sleepFor = time.Duration(delay - int64(time.Millisecond))
			}
			// With a pause signal, wake often enough to notice it.
			if paused != nil {
				sleepFor = min(sleepFor, pausePoll)
			}
			if err := clock.Sleep(ctx, sleepFor); err != nil {
				return false, err
			}
			continue
		}
		for {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			now := clock.Mono()
			if now >= target {
				return false, nil
			}
			// Sleep the kernel's way up to preciseLead before the target,
			// then spin the rest. Spinning the whole slice held a core at
			// 100% once arrivals came faster than every 2 ms (~500/s).
			// Where there is no precise sleep this returns at once and
			// the loop spins as before.
			if rem := target - now; rem > int64(preciseLead) {
				preciseSleep(time.Duration(rem) - preciseLead)
			}
		}
	}
}

// preciseLead is how long before an arrival a precise sleep wakes, so the
// kernel's wake-up latency is spent spinning, not late.
const preciseLead = 30 * time.Microsecond

// pausePoll is how often a wait checks the pause signal.
const pausePoll = 5 * time.Millisecond

// accept applies the queue model:
//
//	if intended >= EndMono && EndMono > StartMono: CausePastEnd
//	if queued[executor] >= cap, or in-flight has reached the scenario ceiling:
//	    Drop  -> CauseDropPolicy or CauseInFlightCeiling
//	    Queue -> CauseQueueFull, or wait for a release when live
//	    Abort -> Abort, and this arrival is not counted
//	if stall: CauseExecutorStalled and the slot stays taken
//	else dispatch. A live dispatch holds the slot until Done.
func (d *driver) accept(ctx context.Context, arr Arrival) (bool, error) {
	if d.cfg.EndMono > d.cfg.StartMono && arr.IntendedMono >= d.cfg.EndMono {
		d.seq.observe(arr.Scenario, arr.trackIndex())
		d.miss(arr, CausePastEnd)
		return false, nil
	}
	// Index is global: on a shard it steps by ShardCount, so taking it mod
	// the executor count directly would leave lanes unused whenever the two
	// share a factor. The shard-local sequence number spreads evenly.
	local := arr.Index
	if d.cfg.ShardCount > 1 {
		local /= uint64(d.cfg.ShardCount)
	}
	ex := int(local % uint64(d.cfg.ExecutorCount))
	waitedOnCeiling := false
	for {
		queueFull, ceiling := d.blocked(ex, arr.Scenario)
		if !queueFull && !ceiling {
			break
		}
		if ceiling && !waitedOnCeiling {
			d.ceilingHit = true
			d.ceilingHits++
			waitedOnCeiling = true
			if d.gens[arr.Scenario].pol == polQueue && d.live && d.cfg.OnCeilingWait != nil {
				d.cfg.OnCeilingWait(arr)
			}
		}
		switch d.gens[arr.Scenario].pol {
		case polDrop:
			d.seq.observe(arr.Scenario, arr.trackIndex())
			if ceiling && !queueFull {
				d.miss(arr, CauseInFlightCeiling)
			} else {
				d.miss(arr, CauseDropPolicy)
			}
			return false, nil
		case polAbort:
			d.abort = true
			if ceiling {
				d.miss(arr, CauseInFlightCeiling)
			}
			return true, nil
		default:
			if !d.live {
				d.seq.observe(arr.Scenario, arr.trackIndex())
				if ceiling && !queueFull {
					d.miss(arr, CauseInFlightCeiling)
				} else {
					d.miss(arr, CauseQueueFull)
				}
				return false, nil
			}
			if err := ctx.Err(); err != nil {
				return true, err
			}
			if d.cfg.EndMono > d.cfg.StartMono && d.clock.Mono() >= d.cfg.EndMono {
				d.seq.observe(arr.Scenario, arr.trackIndex())
				if arr.IntendedMono < d.cfg.EndMono {
					d.miss(arr, CauseQueueBlocked)
				} else {
					d.miss(arr, CausePastEnd)
				}
				return false, nil
			}
			if err := d.waitFreed(ctx); err != nil {
				return true, err
			}
		}
	}
	if d.stall != nil && d.stall(ex, arr.Index) {
		d.seq.observe(arr.Scenario, arr.trackIndex())
		d.occupy(ex, arr.Scenario)
		d.miss(arr, CauseExecutorStalled)
		return false, nil
	}
	d.dispatched++
	dsp := Dispatch{Arrival: arr, Executor: ex}
	if d.live {
		d.occupy(ex, arr.Scenario)
		ex, sc := ex, arr.Scenario
		var once sync.Once
		dsp.done = func() { once.Do(func() { d.release(ex, sc) }) }
	}
	if d.on != nil {
		d.on(dsp)
	}
	if d.keepDispatch {
		d.dispatches = append(d.dispatches, dsp)
	}
	d.seq.observe(arr.Scenario, arr.trackIndex())
	return false, nil
}

func (d *driver) blocked(ex int, scenario uint32) (queueFull, ceiling bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if ex >= 0 && ex < len(d.queued) {
		queueFull = d.queued[ex] >= d.cfg.QueueCap
	}
	if int(scenario) < len(d.inflight) && int(scenario) < len(d.ceilings) {
		ceil := d.ceilings[scenario]
		ceiling = ceil > 0 && d.inflight[scenario] >= int(ceil)
	}
	return queueFull, ceiling
}

func (d *driver) occupy(ex int, scenario uint32) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if ex >= 0 && ex < len(d.queued) {
		d.queued[ex]++
	}
	if int(scenario) < len(d.inflight) {
		d.inflight[scenario]++
	}
}

func (d *driver) release(ex int, scenario uint32) {
	d.mu.Lock()
	if ex >= 0 && ex < len(d.queued) && d.queued[ex] > 0 {
		d.queued[ex]--
	}
	if int(scenario) < len(d.inflight) && d.inflight[scenario] > 0 {
		d.inflight[scenario]--
	}
	d.mu.Unlock()
	// Wake a Queue-policy wait. The send never blocks the executor: a
	// signal already pending covers this release too.
	select {
	case d.freed <- struct{}{}:
	default:
	}
}

// waitFreed blocks an arrival held by the Queue policy until a dispatch
// releases its slot, the schedule's end bound passes, or ctx ends. It used
// to poll every 1 ms, which woke the pinned timing thread a thousand times
// a second while the target was saturated and sent the arrival up to a
// millisecond after its slot was free. A virtual clock only moves when it
// is slept on, so there the wait still advances it by 1 ms.
func (d *driver) waitFreed(ctx context.Context) error {
	if _, virtual := d.clock.(*port.Virtual); virtual || d.freed == nil {
		return d.clock.Sleep(ctx, time.Millisecond)
	}
	var end <-chan time.Time
	if d.cfg.EndMono > d.cfg.StartMono {
		t := time.NewTimer(time.Duration(d.cfg.EndMono - d.clock.Mono()))
		defer t.Stop()
		end = t.C
	}
	select {
	case <-d.freed:
	case <-end:
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

func (d *driver) miss(arr Arrival, cause Cause) {
	d.missN[causeIndex(cause)]++
	if d.cfg.OnMiss != nil {
		d.cfg.OnMiss(Miss{Arrival: arr, Cause: cause})
	}
	if d.keepMiss {
		d.misses = append(d.misses, Miss{Arrival: arr, Cause: cause})
	}
}

func causeIndex(c Cause) int {
	switch c {
	case CauseQueueFull:
		return 0
	case CauseDropPolicy:
		return 1
	case CausePastEnd:
		return 2
	case CauseInFlightCeiling:
		return 4
	case CausePaused:
		return 5
	case CauseQueueBlocked:
		return 6
	default:
		return 3
	}
}

func (d *driver) accounting() Accounting {
	missed := make(map[Cause]uint64)
	if d.missN[0] > 0 {
		missed[CauseQueueFull] = d.missN[0]
	}
	if d.missN[1] > 0 {
		missed[CauseDropPolicy] = d.missN[1]
	}
	if d.missN[2] > 0 {
		missed[CausePastEnd] = d.missN[2]
	}
	if d.missN[3] > 0 {
		missed[CauseExecutorStalled] = d.missN[3]
	}
	if d.missN[4] > 0 {
		missed[CauseInFlightCeiling] = d.missN[4]
	}
	if d.missN[6] > 0 {
		missed[CauseQueueBlocked] = d.missN[6]
	}
	if d.missN[5] > 0 {
		missed[CausePaused] = d.missN[5]
	}
	return Accounting{
		Dispatched:   d.dispatched,
		Missed:       missed,
		Duplicate:    d.seq.duplicate,
		MissingIndex: d.seq.missing,
		Abort:        d.abort,
		CeilingHits:  d.ceilingHits,
	}
}
