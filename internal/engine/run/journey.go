package run

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/interp"
	"github.com/dipjyotimetia/typhon/internal/engine/record"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

// runJourney runs one session of scenario and records its outcome. Arrival
// journeys come from the scheduler, which records their lag at hand-over;
// closed-loop (vus) iterations start when the user is ready, so they have
// no lag. rec is the calling executor's or user's lane of the run's
// recorder. It reports whether the journey could not start because a
// sequential or unique data source ran out.
//
// ctx is the run's context, or for a closed-loop user the run's context
// carrying the user's connection group (opmeta.WithConnGroup).
func (r *runner) runJourney(ctx context.Context, rec *record.Recorder, scenario uint32, index uint64, intended int64) (exhausted bool) {
	cfg := r.cfg
	enter(&r.live.inFlight, &r.live.inFlightPeak)
	defer r.live.inFlight.Add(-1)
	if int(scenario) < len(r.active) {
		r.active[scenario].Add(1)
		defer r.active[scenario].Add(-1)
	}
	defer r.obs.journeyStart(scenario)()
	if cfg.Hold != nil {
		cfg.Hold(ctx)
	}
	_ = r.hooks.SessionAll(ctx)
	slots, derr := rowSlots(r.tables)
	if derr != nil {
		r.dataExhausted(rec, scenario)
		return true
	}
	sctx := ctx
	if r.pipe.Tracing() {
		var endSpan func()
		sctx, endSpan = r.pipe.StartSession(ctx, "journey", r.obs.journeyAttrs(scenario, index)...)
		defer endSpan()
	}
	key := r.sessionKey(scenario, index)
	if r.closeJourney != nil {
		defer r.closeJourney(key)
	}
	// Each op is recorded as it completes, so a long journey holds none
	// of its samples and live progress, intervals, /metrics and
	// abortOnFail see its requests when they happen; the tally keeps only
	// what classifying the journey needs.
	jt := &journeyTally{}
	offset := time.Duration(intended - r.start)
	res, err := interp.Execute(sctx, interp.Request{
		Plan:              cfg.Plan,
		Scenario:          scenario,
		Seed:              int64(cfg.Plan.GetHeader().GetSeed()),
		Shard:             int64(cfg.ShardID),
		ArrivalIndex:      int64(index),
		SessionKey:        key,
		Clock:             r.clock,
		Adapter:           r.adapter,
		Correlator:        r.correlator,
		Debug:             cfg.Debug,
		InitialSlots:      slots,
		IntendedMono:      intended,
		Pool:              r.pool,
		Secrets:           r.secrets,
		OpTimeout:         cfg.OpTimeout,
		AdapterOpTimeouts: r.adapterTimeouts,
		OnOp: func(op interp.OpSample) {
			jt.op(&op, r.recordOp(rec, sctx, scenario, index, op))
		},
		OnCheck: func(c interp.CheckSample) {
			rec.Update(func(tx record.Tx) { r.recordChecks(tx, []interp.CheckSample{c}, offset) })
			r.obs.check(scenario, c)
		},
	})
	r.started.Add(1)
	// Samples a sink did not take (none, with OnOp set) are recorded here.
	for _, op := range res.Ops {
		jt.op(&op, r.recordOp(rec, sctx, scenario, index, op))
	}
	ok, interrupted := jt.classify(res, err, ctx.Err() != nil, r.cutAt)
	r.recordJourney(rec, ctx, scenario, res, err, ok, interrupted && jt.hung, interrupted, intended)
	if cfg.Debug && len(res.Trace) > 0 {
		r.mu.Lock()
		r.traces = append(r.traces, res.Trace...)
		r.mu.Unlock()
	}
	return false
}

// sessionKey names a journey's adapter session, unique per run, scenario
// and journey index: "<run>-<scenario>-<index>".
func sessionKey(runID string, scenario uint32, index uint64) string {
	return fmt.Sprintf("%s-%d-%d", runID, scenario, index)
}

// sessionKey is sessionKey(runID, scenario, index) from the scenario's
// precomputed prefix, in one allocation.
func (r *runner) sessionKey(scenario uint32, index uint64) string {
	if int(scenario) >= len(r.jkeys) {
		return sessionKey(r.cfg.RunID, scenario, index)
	}
	prefix := r.jkeys[scenario].session
	buf := make([]byte, 0, len(prefix)+20)
	buf = append(buf, prefix...)
	buf = strconv.AppendUint(buf, index, 10)
	return string(buf)
}

// journeyKeys are one scenario's evidence keys, built once at setup so a
// journey does not concatenate them.
type journeyKeys struct {
	// session is the session key prefix "<run>-<scenario>-".
	session string
	// outcome holds journeys.<name>.<outcome> for completed,
	// interrupted and failed; nanos is journey_nano:<name>.
	completed, interrupted, failed, nanos string
}

func newJourneyKeys(runID string, names []string) []journeyKeys {
	out := make([]journeyKeys, len(names))
	for i, name := range names {
		out[i] = journeyKeys{
			session:     runID + "-" + strconv.Itoa(i) + "-",
			completed:   "journeys." + name + "." + journeyOutcome(true, false),
			interrupted: "journeys." + name + "." + journeyOutcome(false, true),
			failed:      "journeys." + name + "." + journeyOutcome(false, false),
			nanos:       "journey_nano:" + name,
		}
	}
	return out
}

// outcomeKey is the journeys.<scenario>.<outcome> counter.
func (r *runner) outcomeKey(scenario uint32, ok, interrupted bool) string {
	if int(scenario) >= len(r.jkeys) {
		return "journeys." + r.scenNames[scenario] + "." + journeyOutcome(ok, interrupted)
	}
	k := &r.jkeys[scenario]
	switch {
	case ok:
		return k.completed
	case interrupted:
		return k.interrupted
	}
	return k.failed
}

// dataExhausted records a journey that could not start because a
// sequential or unique data source ran out: it cannot run with the data it
// was written for, so it counts as failed rather than send empty values.
func (r *runner) dataExhausted(rec *record.Recorder, scenario uint32) {
	r.started.Add(1)
	r.failed.Add(1)
	rec.Update(func(tx record.Tx) {
		tx.Add("started", 1)
		tx.Add("ops.errors", 1)
		tx.Add("data_exhausted", 1)
		tx.Add(FailureCounter("data_exhausted", ""), 1)
		tx.Add(r.outcomeKey(scenario, false, false), 1)
	})
	r.obs.journey(r.ctx, scenario, journeyOutcome(false, false), 0)
}

// journeyTally is what classifying a journey needs from its ops, kept as
// they are recorded rather than by holding them: whether one failed the
// journey, when the earliest failure that was not the cut's completed, and
// whether one was a request left hanging (a counted cut-off). Forked
// branches record from their own goroutines.
type journeyTally struct {
	mu        sync.Mutex
	failed    bool
	firstFail int64
	hung      bool
}

func (t *journeyTally) op(op *interp.OpSample, hung bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !op.OK && !op.Tolerated {
		t.failed = true
	}
	// A tolerated failure (onError: continue) does not fail the journey,
	// so it must not make a later cut look like the target's failure.
	if !op.OK && !op.Tolerated && op.ErrorClass != interp.CutOffClass && op.Completed > 0 && (t.firstFail == 0 || op.Completed < t.firstFail) {
		t.firstFail = op.Completed
	}
	if hung {
		t.hung = true
	}
}

// classify is classifyJourney over the tallied ops.
func (t *journeyTally) classify(res interp.Result, err error, cancelled bool, cutAt func() int64) (ok, interrupted bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	ok = err == nil && res.Status == interp.StatusCompleted && !t.failed
	if ok || !cancelled {
		return ok, false
	}
	// A failure that completed before the cut is the target's, not the
	// cut's.
	cut := cutAt()
	if t.firstFail > 0 && t.firstFail < cut {
		return false, false
	}
	return false, true
}

// classifyJourney decides whether a journey completed and, if not, whether
// the hard end cut it off rather than the target failing it. A journey is
// ok when it completed and every op passed or was tolerated. A journey
// that is not ok while the run's context has ended (cancelled) is
// interrupted, unless one of its ops had already failed before the cut
// (cutAt, called only then): that failure is the target's.
func classifyJourney(res interp.Result, err error, cancelled bool, cutAt func() int64) (ok, interrupted bool) {
	var t journeyTally
	for i := range res.Ops {
		t.op(&res.Ops[i], false)
	}
	return t.classify(res, err, cancelled, cutAt)
}

// recordJourney counts the journey's outcome, its end-to-end time and its
// checks into rec, the caller's lane.
//
// hung is set when the journey was cut with a request the target left
// unanswered through the graceful stop (a counted cut_off op); only such
// journeys count against the final window (verdict.InterruptedFinalWindow).
func (r *runner) recordJourney(rec *record.Recorder, ctx context.Context, scenario uint32, res interp.Result, err error, ok, hung, interrupted bool, intended int64) {
	switch {
	case ok:
		r.done.Add(1)
	case interrupted:
		r.interrupted.Add(1)
	default:
		r.failed.Add(1)
	}
	outcome := journeyOutcome(ok, interrupted)
	var journeyNanos int64
	if !interrupted {
		journeyNanos = max(r.clock.Mono()-intended, 0)
	}
	nanosKey := "journey_nano:" + r.scenNames[scenario]
	if int(scenario) < len(r.jkeys) {
		nanosKey = r.jkeys[scenario].nanos
	}
	// One lock round trip per journey, on the caller's lane: at thousands
	// of journeys a second every extra acquisition adds to the convoy the
	// executors sharing that lock form on it.
	rec.Update(func(tx record.Tx) {
		tx.Add("started", 1)
		switch {
		case ok:
			tx.Add("ops.completed", 1)
			tx.Add("completed", 1)
		case interrupted:
			tx.Add("interrupted", 1)
		default:
			tx.Add("ops.errors", 1)
			recordFailure(tx, r.cfg.Plan, res, err)
		}
		tx.Add(r.outcomeKey(scenario, ok, interrupted), 1)
		if fw := r.finalWindowMono; fw > 0 {
			// Both keys exist once the window is on, so the gate reads
			// the windowed rate (verdict.interruptedRate).
			var in, cut uint64
			if intended >= fw {
				in = 1
				if hung {
					cut = 1
				}
			}
			tx.Add(verdict.StartedFinalWindow, in)
			tx.Add(verdict.InterruptedFinalWindow, cut)
		}
		if !interrupted {
			tx.Observe(nanosKey, journeyNanos)
		}
		r.recordChecks(tx, res.Checks, time.Duration(intended-r.start))
	})
	r.obs.journey(ctx, scenario, outcome, journeyNanos)
	r.obs.checks(scenario, res.Checks)
}

// recordOp records one op of a journey: its counters, then its latency
// series. It records into rec, the caller's lane.
//
// An op the hard end cut off after it was sent (interp.CutOffClass) was
// a request the target received: it counts in ops.total as a failed op of
// class cut_off, so error-rate thresholds see it, and its latency is
// censored at the cut (at least cut time minus intended time), so the
// percentiles are a lower bound rather than missing the slowest requests.
// Its journey still counts as interrupted, not failed.
//
// It reports whether the op was a counted cut-off: a request the target
// left unanswered through the graceful stop.
func (r *runner) recordOp(rec *record.Recorder, sctx context.Context, scenario uint32, index uint64, op interp.OpSample) (hung bool) {
	// Extra phase names beyond the run's cap are dropped before any sink
	// sees them, so evidence, /metrics and OTLP agree.
	r.phaseNames.Filter(&op.Phases)
	// Error classes and native codes from adapters are bounded before any
	// sink sees them, so an out-of-process adapter cannot grow the
	// evidence counters or the Prometheus series without bound.
	if r.labels.bound(&op) {
		rec.Add(OtherStatusKey, 1)
	}
	if op.ErrorClass == interp.CutOffClass {
		cut := r.cutAt()
		if !r.cutOffCounts(&op, cut) {
			// An edge effect of how the run ended, not the target's
			// answer: counted apart, outside the requests and their
			// latency (see cutOffCounts).
			rec.Add(CutOffEdgeKey, 1)
			return false
		}
		op.OK = false
		op.Completed = max(op.Completed, cut)
		hung = true
	}
	r.obs.op(sctx, scenario, int64(index), &op)
	timed := !(op.Intended <= 0 || op.Completed < op.Intended)
	ms := r.keys.forOp(op.MetricID)
	if timed {
		r.live.observe(op.Completed-op.Intended, op.OK, op.MetricID)
	}
	// The op's counters and its latency series go in under one lock.
	rec.Update(func(tx record.Tx) {
		r.countOpTx(tx, scenario, &op)
		if !timed {
			return
		}
		for _, m := range ms {
			v, ok := m.value(op)
			if !ok {
				continue
			}
			m.observe(tx, m.key, v)
			if op.OK && m.okKey != "" {
				tx.Observe(m.okKey, v)
			}
			countGood(tx, m.keys, v, op.OK)
			for _, w := range m.windows {
				if w.win.Contains(time.Duration(op.Intended - r.start)) {
					m.observe(tx, w.series, v)
					countGood(tx, w.keys, v, op.OK)
				}
			}
		}
	})
	if !timed {
		return hung
	}
	for _, m := range ms {
		if v, ok := m.value(op); ok {
			r.pipe.RecordLatency(sctx, m.key, v)
		}
	}
	// Scheduler lag is taken where the scheduler hands the arrival over
	// (see dispatch), not here: the op's dispatch time also holds the
	// executor queue wait, hooks, data and rendering.
	return hung
}

// CutOffEdgeKey counts requests that were in flight when the run ended
// but are not counted as requests: the run was stopped early (an
// abortOnFail threshold, an overload abort, the caller), or had no
// graceful stop, or the request was sent too late in the graceful stop to
// say anything about the target. They are kept out of ops.total, the error
// counters and the latency series, and reported on their own.
const CutOffEdgeKey = "ops.cut_off"

// cutOffCounts reports whether an op the run's end cut off counts as a
// failed request of class cut_off (a request the target left hanging), or
// is an edge effect of how the run ended. It counts only when the run
// ended at its hard end, not stopped early, and the op was outstanding
// through the whole graceful stop. A run its caller stopped (SIGINT, a
// fleet worker's lost lease) was stopped early too: the cut was the
// caller's, not the target's.
func (r *runner) cutOffCounts(op *interp.OpSample, cut int64) bool {
	if r.abortReason() != "" || r.aborted.Load() || r.parent.Err() != nil {
		return false
	}
	// Without a graceful stop every request in flight at the hard end is
	// cut, however healthy the target: counting them as errors failed
	// error-rate thresholds on a target that answered everything, and
	// their censored latencies (0-30 ms) pulled the low percentiles down.
	// With one, a request sent late in it was cut before the target had
	// the graceful stop to answer; only one outstanding through all of it
	// was left hanging, and its censored latency (at least the graceful
	// stop) cannot pull a percentile down.
	if r.grace <= 0 {
		return false
	}
	sent := op.Dispatched
	if sent <= 0 {
		sent = op.Intended
	}
	return cut-sent >= int64(r.grace)
}

// countOpTx adds an op's per-op counters: requests sent, bytes (run-wide
// and per scenario), failures by class and by protocol status, and the
// plan's metric counts; and its phase histograms. One lock round trip per
// op, with prebuilt keys.
func (r *runner) countOpTx(tx record.Tx, scenario uint32, op *interp.OpSample) {
	keys := r.opKeys.forOp(scenario, op.PlanStep)
	{
		tx.Add("ops.total", 1)
		if op.BytesSent > 0 {
			tx.Add("bytes.sent", uint64(op.BytesSent))
		}
		if op.BytesRecv > 0 {
			tx.Add("bytes.received", uint64(op.BytesRecv))
		}
		if !op.OK {
			tx.Add("ops.failed", 1)
			tx.Add(failedKey(op.ErrorClass), 1)
			switch op.ErrorClass {
			case "transport", "socket", "generator_fault":
				tx.NoteSocketError()
			}
		}
		if op.NativeCode != 0 {
			tx.Add(statusKey(op.NativeCode), 1)
		}
		recordPhasesAndBytes(tx, keys, op)
		for _, m := range r.keys.forOp(op.MetricID) {
			m.count(tx, m.keys, op.OK)
			for _, w := range m.windows {
				if w.win.Contains(time.Duration(op.Intended - r.start)) {
					m.count(tx, w.keys, op.OK)
				}
			}
		}
	}
}
