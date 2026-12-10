// Package scheduler generates intended arrivals for one shard and admits
// them to per-executor queues under Drop, Queue, and Abort.
//
// Account and Simulate are discrete-event: nothing waits on a clock, and a
// non-stall dispatch has zero service time. Run is the timing thread. It
// sleeps until each arrival is due, then applies the same admission rules.
// A live dispatch occupies one queue slot until Dispatch.Release is drained
// on the timing thread. A stall wedges a slot until the run ends.
package scheduler

import (
	"context"
	"fmt"
	"sort"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/engine/port"
)

// Cause is why an arrival was not dispatched.
type Cause string

const (
	CauseQueueFull       Cause = "queue_full"
	CauseDropPolicy      Cause = "drop_policy"
	CausePastEnd         Cause = "past_end"
	CauseExecutorStalled Cause = "executor_stalled"
)

// Arrival is one generated visit, addressed by its original index.
type Arrival struct {
	Scenario     uint32
	Index        uint64
	IntendedMono int64
}

// Miss is an arrival rejected by an overload rule or the end bound.
type Miss struct {
	Arrival Arrival
	Cause   Cause
}

// Dispatch is an arrival handed to an executor.
// Release returns the executor slot. It is set only by Run, is safe to call
// once from any goroutine, and does not block. Account and Simulate leave it nil.
type Dispatch struct {
	Arrival  Arrival
	Executor int
	Release  func()
}

// Config bounds one shard of a run. ShardCount of 0 or 1 disables
// partitioning. QueueCap and ExecutorCount fall back to 1024 and 1 when
// they are not positive.
type Config struct {
	Seed          uint64
	ShardID       uint32
	ShardCount    uint32
	QueueCap      int
	StartMono     int64
	EndMono       int64
	ExecutorCount int
	MaxArrivals   uint64
	Think         time.Duration
	// Scenarios limits generation to these indexes. Nil runs every scenario.
	Scenarios []uint32
}

// Accounting is the admission tally. Missed counts causes that occurred.
// Duplicate and MissingIndex stay zero when every index is produced once.
type Accounting struct {
	Dispatched   uint64
	Missed       map[Cause]uint64
	Duplicate    uint64
	MissingIndex uint64
	Abort        bool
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

// Run drives a clock. Queue policy sleeps 1ms at a time until the executor
// queue has room, the context is done, or monotonic time reaches EndMono,
// instead of recording CauseQueueFull. onDispatch runs on the timing thread
// before Run continues. The callback must call Release when that arrival
// finishes so the queue slot can be reused. Stall is not part of this entry point.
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
	buf := d.cfg.ExecutorCount * d.cfg.QueueCap
	if buf < 1 {
		buf = 1
	}
	d.releases = make(chan int, buf)
	if err := d.loop(ctx, clock); err != nil {
		return d.misses, err
	}
	return d.misses, nil
}

// P99 is the nearest-rank 99th percentile: the value at ceil(0.99*n)-1
// after sorting a copy. An empty sample is 0.
func P99(samples []int64) int64 {
	n := len(samples)
	if n == 0 {
		return 0
	}
	ordered := make([]int64, n)
	copy(ordered, samples)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
	idx := (n*99+99)/100 - 1
	if idx < 0 {
		idx = 0
	}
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
	pol          []policy
	releases     chan int
	seq          *seqTracker
	dispatched   uint64
	missN        [4]uint64
	abort        bool
	keepMiss     bool
	keepDispatch bool
	dispatches   []Dispatch
	misses       []Miss
	live         bool
	clock        port.Clock
	on           func(Dispatch)
}

func newDriver(plan *planv0.Plan, cfg Config, stall func(executor int, index uint64) bool, keepMiss, keepDispatch bool) (*driver, error) {
	cfg = normalize(cfg)
	gens, pols, err := compile(plan, cfg)
	if err != nil {
		return nil, err
	}
	return &driver{
		cfg:          cfg,
		gens:         gens,
		pol:          pols,
		merge:        newMerger(gens),
		stall:        stall,
		queued:       make([]int, cfg.ExecutorCount),
		seq:          newSeqTracker(len(plan.GetScenarios()), cfg),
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
			if err := waitUntil(ctx, clock, arr.IntendedMono, d.drainReleases); err != nil {
				return err
			}
		}
		stop, err := d.accept(ctx, arr)
		if err != nil || stop {
			return err
		}
	}
}

// waitUntil blocks until the clock reaches target. Gaps longer than 2 ms
// sleep until 1 ms before the deadline. The last slice is spun on a real
// clock, because a timer that wakes late would spend the 2 ms scheduler-lag
// budget on the arrival itself. A virtual clock does not move while this
// function reads it, so the whole remainder is applied with Sleep.
func waitUntil(ctx context.Context, clock port.Clock, target int64, drain func()) error {
	_, virtual := clock.(*port.Virtual)
	for {
		if drain != nil {
			drain()
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		now := clock.Mono()
		if now >= target {
			return nil
		}
		delay := target - now
		if virtual || delay > int64(2*time.Millisecond) {
			sleepFor := time.Duration(delay)
			if !virtual {
				sleepFor = time.Duration(delay - int64(time.Millisecond))
			}
			if err := clock.Sleep(ctx, sleepFor); err != nil {
				return err
			}
			continue
		}
		for {
			if drain != nil {
				drain()
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if clock.Mono() >= target {
				return nil
			}
		}
	}
}

func (d *driver) drainReleases() {
	if d.releases == nil {
		return
	}
	for {
		select {
		case ex := <-d.releases:
			if ex >= 0 && ex < len(d.queued) && d.queued[ex] > 0 {
				d.queued[ex]--
			}
		default:
			return
		}
	}
}

// accept applies the queue model:
//
//	if intended >= EndMono && EndMono > StartMono: CausePastEnd
//	if queued[executor] >= cap:
//	    Drop  -> CauseDropPolicy
//	    Queue -> CauseQueueFull, or Sleep(1ms) when live
//	    Abort -> Abort, and this arrival is not counted
//	if stall: CauseExecutorStalled and the slot stays taken
//	else dispatch (service time 0, slot unchanged)
func (d *driver) accept(ctx context.Context, arr Arrival) (bool, error) {
	if d.cfg.EndMono > d.cfg.StartMono && arr.IntendedMono >= d.cfg.EndMono {
		d.seq.observe(arr.Scenario, arr.Index)
		d.miss(arr, CausePastEnd)
		return false, nil
	}
	ex := int(arr.Index % uint64(d.cfg.ExecutorCount))
	pol := polDrop
	if int(arr.Scenario) < len(d.pol) {
		pol = d.pol[arr.Scenario]
	}
	for {
		d.drainReleases()
		if d.queued[ex] < d.cfg.QueueCap {
			break
		}
		switch pol {
		case polDrop:
			d.seq.observe(arr.Scenario, arr.Index)
			d.miss(arr, CauseDropPolicy)
			return false, nil
		case polAbort:
			d.abort = true
			return true, nil
		default:
			if !d.live {
				d.seq.observe(arr.Scenario, arr.Index)
				d.miss(arr, CauseQueueFull)
				return false, nil
			}
			if err := ctx.Err(); err != nil {
				return true, err
			}
			if d.cfg.EndMono > d.cfg.StartMono && d.clock.Mono() >= d.cfg.EndMono {
				d.seq.observe(arr.Scenario, arr.Index)
				d.miss(arr, CausePastEnd)
				return false, nil
			}
			if err := d.clock.Sleep(ctx, time.Millisecond); err != nil {
				return true, err
			}
		}
	}
	if d.stall != nil && d.stall(ex, arr.Index) {
		d.seq.observe(arr.Scenario, arr.Index)
		d.queued[ex]++
		d.miss(arr, CauseExecutorStalled)
		return false, nil
	}
	d.dispatched++
	dsp := Dispatch{Arrival: arr, Executor: ex}
	if d.releases != nil {
		d.queued[ex]++
		slot := ex
		dsp.Release = func() {
			select {
			case d.releases <- slot:
			default:
			}
		}
	}
	if d.on != nil {
		d.on(dsp)
	}
	if d.keepDispatch {
		d.dispatches = append(d.dispatches, dsp)
	}
	d.seq.observe(arr.Scenario, arr.Index)
	return false, nil
}

func (d *driver) miss(arr Arrival, cause Cause) {
	d.missN[causeIndex(cause)]++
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
	return Accounting{
		Dispatched:   d.dispatched,
		Missed:       missed,
		Duplicate:    d.seq.duplicate,
		MissingIndex: d.seq.missing,
		Abort:        d.abort,
	}
}
