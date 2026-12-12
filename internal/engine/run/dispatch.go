package run

import (
	"context"
	"errors"
	"sync"

	"github.com/dipjyotimetia/pulseforge/internal/engine/record"
	"github.com/dipjyotimetia/pulseforge/internal/engine/scheduler"
)

// startExecutors starts cfg.Executors goroutines that run arrivals from
// the shared job queue until it is closed. Executor i records into lane
// i of the recorder's lanes, round robin. Wait on the returned group after
// closing r.jobs.
func (r *runner) startExecutors() *sync.WaitGroup {
	var wg sync.WaitGroup
	for i := range r.cfg.Executors {
		wg.Add(1)
		go func(ch <-chan queuedArrival, rec *record.Recorder) {
			defer wg.Done()
			for q := range ch {
				r.execute(rec, q)
			}
		}(r.jobs, r.lane(i))
	}
	return &wg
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
	r.runJourney(rec, d.Arrival.Scenario, d.Arrival.Index, d.Arrival.IntendedMono)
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
		QueueCap:       r.queueCap,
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

// dispatch hands an arrival to the executor queue. Scheduler lag is the
// generator's: from the arrival's intended time to its hand-over. The wait
// for an executor is its own series (queue_wait_nano).
func (r *runner) dispatch(d scheduler.Dispatch) {
	rec := r.sched
	sent := r.clock.Mono()
	lag := max(sent-d.Arrival.IntendedMono, 0)
	select {
	case r.jobs <- queuedArrival{d: d, sent: sent}:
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
