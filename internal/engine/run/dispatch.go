package run

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/record"
	"github.com/dipjyotimetia/typhon/internal/engine/scheduler"
)

// startExecutors starts the executor pool that runs arrivals from the
// shared job queue until it is closed: cfg.Executors goroutines, which an
// elastic pool (no --executors) grows while arrivals queue and shrinks
// when executors sit idle. Executor i records into lane i of the
// recorder's lanes, round robin. Wait on the returned group after closing
// r.jobs.
func (r *runner) startExecutors() *sync.WaitGroup {
	r.execs = newExecutorPool(r, r.cfg.Executors, r.cfg.executorMax)
	return r.execs.start()
}

// executorPool is the run's executors. A fixed pool keeps its size; an
// elastic one (max > min) spawns an executor whenever an arrival is
// queued with none idle, up to max, and a reaper retires executors that
// stayed idle, down to min. Queue wait (queue_wait_nano, the
// p99_queue_wait gate) then measures only the pool at its ceiling or a
// starved CPU, not a pool sized too small for the load.
type executorPool struct {
	r        *runner
	jobs     chan queuedArrival
	wg       sync.WaitGroup
	min, max int64
	// live counts executors; idle those waiting for an arrival, counted
	// from before the goroutine starts so grow never overshoots.
	live, idle atomic.Int64
	// next numbers executors for their recorder lane.
	next atomic.Int64
	// peak is the most executors live at once.
	peak atomic.Int64
	// retire takes one idle executor out of an elastic pool per receive;
	// nil for a fixed pool.
	retire chan struct{}
	stop   chan struct{}
	// run executes one arrival: the runner's execute (tests replace it).
	run func(*record.Recorder, queuedArrival)
}

// executorIdleWindow is how long an elastic pool must have had idle
// executors before the reaper retires some.
const executorIdleWindow = 5 * time.Second

func newExecutorPool(r *runner, n, limit int) *executorPool {
	p := &executorPool{r: r, jobs: r.jobs, min: int64(max(n, 1)), run: r.execute}
	p.max = p.min
	if int64(limit) > p.min {
		p.max = int64(limit)
		p.retire = make(chan struct{})
		p.stop = make(chan struct{})
	}
	return p
}

func (p *executorPool) start() *sync.WaitGroup {
	for range p.min {
		p.spawn()
	}
	if p.retire != nil {
		go p.reap()
	}
	return &p.wg
}

// elastic reports whether the pool may change size.
func (p *executorPool) elastic() bool { return p.retire != nil }

// spawn starts one executor. Only the timing thread (start, grow) spawns,
// so the WaitGroup never grows while Execute waits on it.
func (p *executorPool) spawn() {
	n := p.live.Add(1)
	for {
		old := p.peak.Load()
		if n <= old || p.peak.CompareAndSwap(old, n) {
			break
		}
	}
	p.idle.Add(1)
	rec := p.r.lane(int(p.next.Add(1) - 1))
	p.wg.Go(func() { p.work(rec) })
}

// grow spawns executors for arrivals queued with no idle executor to take
// them, up to max. The timing thread calls it after each hand-over.
func (p *executorPool) grow() {
	if p == nil || !p.elastic() {
		return
	}
	for int64(len(p.jobs)) > p.idle.Load() && p.live.Load() < p.max {
		p.spawn()
	}
}

func (p *executorPool) work(rec *record.Recorder) {
	for {
		select {
		case q, ok := <-p.jobs:
			p.idle.Add(-1)
			if !ok {
				p.live.Add(-1)
				return
			}
			p.run(rec, q)
			p.idle.Add(1)
		case <-p.retire:
			// The token can race a hand-over: grow may have counted this
			// executor as idle for an arrival queued just now, and spawned
			// none. Leave only if the arrivals queued are fewer than the
			// executors still idle; otherwise keep serving. Either grow
			// reads idle after this decrement and spawns, or this reads
			// the queued arrival and stays.
			if n := p.idle.Add(-1); int64(len(p.jobs)) > n {
				p.idle.Add(1)
				continue
			}
			p.live.Add(-1)
			return
		}
	}
}

// reap retires half of the executors that stayed idle for a whole
// executorIdleWindow, never below min, until the pool is closed.
func (p *executorPool) reap() {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	ticks := int(executorIdleWindow / time.Second)
	low, seen := int64(-1), 0
	for {
		select {
		case <-p.stop:
			return
		case <-t.C:
		}
		idle := p.idle.Load()
		if low < 0 || idle < low {
			low = idle
		}
		if seen++; seen < ticks {
			continue
		}
		spare := min(low/2, p.live.Load()-p.min)
		for range spare {
			// Only an executor waiting in work takes the token, so a
			// busy pool loses none.
			select {
			case p.retire <- struct{}{}:
			default:
			}
		}
		low, seen = -1, 0
	}
}

// close stops the reaper. Executors end when the job queue is closed.
func (p *executorPool) close() {
	if p != nil && p.stop != nil {
		close(p.stop)
	}
}

// execute runs one queued arrival, or counts it missed when the hard end
// came while it waited. rec is the executor's lane.
func (r *runner) execute(rec *record.Recorder, q queuedArrival) {
	d := q.d
	defer d.Done()
	if r.ctx.Err() != nil {
		// Still queued at the hard end: it was due but never started, so
		// it is missed, not a journey.
		rec.Update(func(tx record.Tx) {
			tx.Add("missed", 1)
			tx.NoteMiss("hard_end")
		})
		r.missed.Add(1)
		return
	}
	rec.Observe(queueWaitSeries, max(r.clock.Mono()-q.sent, 0))
	r.runJourney(r.ctx, rec, d.Arrival.Scenario, d.Arrival.Index, d.Arrival.IntendedMono)
}

// schedule runs the open-loop arrival scheduler until the schedule ends.
// An overload abort cancels the run and is recorded, not returned.
func (r *runner) schedule() error {
	cfg := r.cfg
	rec := r.sched
	_, err := scheduler.Run(r.ctx, cfg.Plan, scheduler.Config{
		Seed:           cfg.Plan.GetHeader().GetSeed(),
		ShardID:        cfg.ShardID,
		ShardCount:     cfg.ShardCount,
		ExecutorCount:  cfg.Executors,
		QueueCap:       r.admitCap(),
		MaxArrivals:    r.budget.maxArrivals,
		StartMono:      r.start,
		SkipBeforeMono: r.skipBefore,
		EndMono:        r.endMono,
		OnlyScenarios:  cfg.Scenarios,
		Paused:         cfg.Pause,
		OnMiss:         r.noteMiss,
		OnCeilingWait: func(scheduler.Arrival) {
			// Queue policy: the arrival waits for the in-flight ceiling
			// and goes out late. Not a miss, but the designed rate was
			// not held, which the in_flight_ceiling_hit gate judges.
			rec.Add("in_flight_ceiling_hit", 1)
		},
	}, r.clock, r.dispatch)
	if errors.Is(err, scheduler.ErrAborted) {
		r.aborted.Store(true)
		r.cancel()
		err = nil
	}
	return err
}

// admitCap is the scheduler's admission bound per executor lane (it
// counts arrivals queued or running). A fixed pool admits QueueCap
// arrivals a lane; an elastic pool also its growth, spread over the
// lanes, so the pool can reach its ceiling.
func (r *runner) admitCap() int {
	grow := max(r.cfg.executorMax-r.cfg.Executors, 0)
	lanes := max(r.cfg.Executors, 1)
	return r.queueCap + (grow+lanes-1)/lanes
}

// dispatch hands an arrival to the executor queue. Scheduler lag is the
// generator's: from the arrival's intended time to its hand-over. The wait
// for an executor is its own series (queue_wait_nano).
func (r *runner) dispatch(d scheduler.Dispatch) {
	rec := r.sched
	sent := r.clock.Mono()
	lag := max(sent-d.Arrival.IntendedMono, 0)
	select {
	case r.jobs <- queuedArrival{d: d, sent: sent}:
		r.execs.grow()
		rec.Update(func(tx record.Tx) {
			tx.Add("scheduled", 1)
			tx.Add("dispatched", 1)
			tx.NoteLag(lag)
		})
		r.obs.lag(lag)
	case <-r.ctx.Done():
		d.Done()
		rec.Add("scheduled", 1)
		rec.Add("missed", 1)
		r.missed.Add(1)
		rec.NoteMiss("cancelled")
		r.obs.dropped(context.Background(), d.Arrival.Scenario)
	default:
		// The executor queue is full: the arrival is dropped. A drop is a
		// missed arrival for the open-loop gate; "dropped" keeps the
		// breakdown.
		d.Done()
		rec.Add("scheduled", 1)
		rec.Add("dropped", 1)
		rec.Add("missed", 1)
		r.missed.Add(1)
		rec.NoteMiss("queue_full")
		r.obs.dropped(context.Background(), d.Arrival.Scenario)
	}
}

// noteMiss counts one scheduler miss as it happens (on the timing thread),
// so the run never holds a list of every dropped arrival and the interval
// snapshots see misses when they occur.
func (r *runner) noteMiss(m scheduler.Miss) {
	rec := r.sched
	r.misses++
	r.obs.miss(context.Background(), m)
	for _, key := range missCounters(m.Cause) {
		rec.Add(key, 1)
	}
	switch m.Cause {
	case scheduler.CausePaused, scheduler.CausePastEnd:
	default:
		r.missed.Add(1)
		rec.NoteMiss(string(m.Cause))
	}
}

// missCounters are the counters one scheduler miss adds, in order.
//
//   - paused: never offered, so kept out of scheduled and missed and a
//     pause does not count against the arrival-rate gate.
//   - past_end: intended at or after the end, outside the window, so it
//     was never due. It is neither scheduled nor missed.
//   - in-flight ceiling or queue blocked: intended inside the window, so
//     like any drop it counts as scheduled (TIMING.md) and keeps the
//     missed rate at or below 1.
//   - anything else is a drop.
func missCounters(cause scheduler.Cause) []string {
	switch cause {
	case scheduler.CausePaused:
		return []string{"paused"}
	case scheduler.CausePastEnd:
		return []string{"past_end"}
	case scheduler.CauseInFlightCeiling:
		return []string{"in_flight_ceiling_hit", "scheduled", "missed"}
	case scheduler.CauseQueueBlocked:
		return []string{"scheduled", "missed"}
	default:
		return []string{"scheduled", "dropped", "missed"}
	}
}
