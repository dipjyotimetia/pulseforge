package run

import (
	"time"
)

// progress reports the live progress line and OnProgress: requests and
// errors so far, rate and p95 over the last window, in-flight journeys,
// active users and missed arrivals. final prints the console line whether
// or not it is due.
func (r *runner) progress(now time.Time, final bool) {
	c := r.rec.Counters()
	p := Progress{
		Elapsed:  min(now.Sub(r.wallStart), r.hard),
		Total:    r.hard,
		Requests: c["ops.total"],
		Errors:   c["ops.failed"],
		Missed:   r.missed.Load(),
		InFlight: r.live.inFlight.Load(),
		VUs:      r.live.vus.Load(),
	}
	if r.cfg.OnProgress != nil {
		q := p
		q.WindowRequests, q.WindowErrors, q.WindowP95 = r.live.take(winTick)
		q.WindowLatency = r.live.takeWindow()
		q.StepLatency = r.live.takeSteps()
		q.Window = now.Sub(r.lastTick)
		r.lastTick = now
		r.cfg.OnProgress(q)
	}
	if r.con != nil && (final || r.con.due(now)) {
		p.WindowRequests, p.WindowErrors, p.WindowP95 = r.live.take(winPrint)
		p.Window = now.Sub(r.con.last)
		r.con.print(now, p, final)
	}
}

// startStatus starts the status goroutine: the progress line every second
// and an interval snapshot every cfg.Interval (IntervalFor(hard) when
// unset), so the bundle has a time series, not only run totals. Call the
// returned stop once the run's load has finished; it returns when the
// goroutine has exited.
func (r *runner) startStatus() (stop func()) {
	if !r.cfg.NoProgress {
		r.con = newConsole(r.cfg.Status, r.wallStart)
	}
	r.lastTick = r.wallStart
	every := r.cfg.Interval
	if every <= 0 {
		every = IntervalFor(r.hard)
	}
	r.lastSnap = time.Now().UnixNano()
	r.partial = newPartialWriter(r.cfg.OutDir, r.cfg.Status)
	quit := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(time.Second)
		defer t.Stop()
		snap := time.NewTicker(every)
		defer snap.Stop()
		for {
			select {
			case <-quit:
				return
			case <-t.C:
				now := time.Now()
				r.progress(now, false)
				r.checkAbort(now)
			case <-snap.C:
				r.snapshot(time.Now().UnixNano())
			}
		}
	}()
	return func() {
		close(quit)
		<-done
	}
}

// snapshot cuts the interval from the last snapshot to now.
func (r *runner) snapshot(now int64) {
	snap := r.rec.SnapshotWith(r.lastSnap, now, r.sampleGauges())
	// A snapshot streamed to the partial directory is read back from
	// there into the bundle; only those that could not be saved stay in
	// memory, so a long run does not hold every interval.
	if !r.partial.add(snap) {
		r.intervals = append(r.intervals, snap)
	}
	r.lastSnap = now
}
