package run

import (
	"context"
	"maps"
	"strings"
	"time"

	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/bundle"
	"github.com/dipjyotimetia/typhon/internal/engine/interp"
	"github.com/dipjyotimetia/typhon/internal/engine/scheduler"
	"github.com/dipjyotimetia/typhon/internal/engine/slo"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

// finish judges the run and writes its evidence bundle and summary.json.
// schedErr is the scheduler's error: it fails the run only when nothing
// started and nothing else (an abort or the caller) ended it.
func (r *runner) finish(schedErr error) (Summary, error) {
	cfg := r.cfg
	rec := r.rec
	// All journeys have drained. Keep additive durations so a fleet verdict
	// is weighted by worker runtime, never by the number of scheduled arrivals.
	rec.Add("credit_window_nano", uint64(max(1, r.clock.Mono()-max(r.start, r.skipBefore))))
	rec.Add("credit_wait_nano", r.pressure.elapsed)
	rec.SampleCPU()
	metricsDone := r.obs.finish(context.Background(), rec)
	r.mu.Lock()
	traceCopy := append([]interp.StepTrace(nil), r.traces...)
	r.mu.Unlock()
	// Latency samples went to OTel as they were observed; only the
	// counters are pushed at the end.
	r.pipe.RecordCounters(r.ctx, rec.Counters())
	r.progress(time.Now(), true)
	if schedErr != nil && r.started.Load() == 0 && !r.aborted.Load() && r.parent.Err() == nil {
		return Summary{ExitCode: 3}, schedErr
	}

	gates := cfg.Gates
	if gates == nil {
		gates = verdict.DefaultGates()
	}
	report := verdict.Evaluate(verdict.Input{
		Plan:       cfg.Plan,
		Counters:   rec.Counters(),
		Histograms: rec.HistogramsOf(verdict.HistogramSeries(cfg.Plan, gates)),
		Gates:      gates,
	})
	// Failed journeys of a scenario with an SLO are judged by its error
	// budget, not counted against the run on their own.
	failed := slo.UncoveredFailures(cfg.Plan, rec.Counters(), r.failed.Load())
	report = judgeRun(report, r.aborted.Load(), failed, r.parent.Err() != nil)
	if r.noLoadOffered(rec.Counters()) {
		report = judgeNoLoad(report)
	}
	report = judgeAbort(report, r.abortReason())

	nowUnix := time.Now().UnixNano()
	endUnix := clampEnd(nowUnix, r.hardEndUnix, r.lastSnap)
	r.sendEndUnix = sendEnd(nowUnix, r.hardEndUnix, r.wallStart.UnixNano())
	r.drainNano = max(nowUnix-r.sendEndUnix, 0)
	r.intervals = append(r.intervals, rec.SnapshotWith(r.lastSnap, endUnix, r.sampleGauges()))
	// Journeys that ran the process out of open files must not cost the
	// run its evidence: free the descriptors held back for it.
	if r.releaseFiles != nil {
		r.releaseFiles()
	}
	files, err := r.bundleFiles(report, endUnix)
	if err == nil {
		err = bundle.Write(cfg.OutDir, files)
	}
	if err != nil {
		return Summary{ExitCode: 3, Report: report, Trace: traceCopy}, err
	}
	r.partial.done()
	writeSummaryJSON(cfg.OutDir, cfg.Status)
	return Summary{
		RunID: cfg.RunID,
		// Dense copies (~196 KB a series), so not the per-step phase
		// series (seven a step: ~400 MB on a 300-step plan): nothing that
		// reads the summary needs them, and the bundle has them all.
		Histograms:  rec.HistogramsOf(summarySeries),
		Duration:    time.Duration(r.sendEndUnix - r.wallStart.UnixNano()),
		Drain:       time.Duration(r.drainNano),
		Counters:    rec.Counters(),
		ExitCode:    report.ExitCode,
		Report:      report,
		BundleDir:   cfg.OutDir,
		Dispatched:  r.started.Load(),
		Misses:      r.misses,
		Failed:      r.failed.Load(),
		Interrupted: r.interrupted.Load(),
		Completed:   r.done.Load(),
		ExecutorsPeak: func() int {
			if r.execs == nil {
				return 0
			}
			return int(r.execs.peak.Load())
		}(),
		Trace:       traceCopy,
		StartedAt:   r.wallStart,
		MetricsDone: metricsDone,
	}, nil
}

// judgeRun folds how the run ended into the gate verdict. An overload
// abort is invalid (exit 2); otherwise a failed journey fails a passing
// run (exit 1). A run the caller cut short (a signal, an operator abort)
// did not send the plan's load, so it is invalid whatever else happened.
func judgeRun(report verdict.Report, aborted bool, failed uint64, interrupted bool) verdict.Report {
	if aborted {
		report.Invalid = true
		report.ExitCode = 2
		report.Validity = append(report.Validity, failedSignal("overload_abort"))
	} else if report.ExitCode == 0 && failed > 0 {
		report.ExitCode = 1
		report.JourneyFail = true
	}
	if interrupted {
		report.Invalid = true
		report.ExitCode = 2
		report.ObjectiveFail = false
		report.JourneyFail = false
		report.Validity = append(report.Validity, failedSignal("run_interrupted"))
	}
	return report
}

// noLoadOffered reports whether a standalone run whose plan intended load
// offered none: no arrival was scheduled and no closed-loop iteration or
// journey started, as when setup or the start-up took the whole run. Such
// a run measured nothing, so it cannot pass. A fleet worker is judged by
// its controller, which sees the whole fleet's load (a worker's share can
// be empty); a run the caller cut short is already invalid.
func (r *runner) noLoadOffered(c map[string]uint64) bool {
	if r.cfg.AwaitStart != nil || r.cfg.Debug || r.aborted.Load() || r.parent.Err() != nil {
		return false
	}
	if c["scheduled"]+c["vu_iterations"]+c["started"]+r.started.Load() > 0 {
		return false
	}
	return intendsLoad(r.cfg.Plan, r.cfg.Scenarios, r.budget.planned)
}

// intendsLoad reports whether the plan's selected scenarios design any
// load: arrivals over the run's window, or closed-loop users.
func intendsLoad(plan *planv0.Plan, only []uint32, planned uint64) bool {
	if planned > 0 {
		return true
	}
	for i, sc := range plan.GetScenarios() {
		if sc == nil || !scenarioSelected(only, uint32(i)) {
			continue
		}
		if _, vu, err := scheduler.ParseVUs(sc.GetWorkloadModel()); err == nil && vu {
			return true
		}
	}
	return false
}

// judgeNoLoad makes a run that offered no load invalid.
func judgeNoLoad(report verdict.Report) verdict.Report {
	report.Invalid = true
	report.ExitCode = 2
	report.ObjectiveFail = false
	report.JourneyFail = false
	report.Validity = append(report.Validity, failedSignal("no_load_offered"))
	return report
}

// failedSignal is a validity record for a run-level signal that fired.
func failedSignal(name string) evidencev0.ValidityRecord {
	return evidencev0.ValidityRecord{
		Signal:     name,
		Observed:   1,
		Limit:      0,
		Comparison: "eq",
		Passed:     false,
	}
}

// clampEnd is the collection window's end: now, but never past the hard
// end and never before the last interval snapshot.
func clampEnd(now, hardEndUnix, lastSnap int64) int64 {
	end := min(now, hardEndUnix)
	return max(end, lastSnap)
}

// sendEnd is the end of the send window: the hard end, or the run's
// natural finish when every arrival and iteration was done before it.
// Journeys still in flight at the hard end drain during the graceful stop
// after it; that drain is not part of the window rates are computed over,
// or a run with a long graceful stop would report a lower request rate
// than it sent.
func sendEnd(nowUnix, hardEndUnix, startUnix int64) int64 {
	end := nowUnix
	if hardEndUnix > 0 {
		end = min(end, hardEndUnix)
	}
	return max(end, startUnix)
}

// summarySeries are the run-total series Summary.Histograms holds: all
// but the per-step phase series (phase_nano:<phase>:<scenario>.<step>),
// which only the evidence bundle carries.
func summarySeries(k string) bool {
	return !strings.HasPrefix(k, phaseSeriesPrefix) || strings.Count(k, ":") < 2
}

// bundleFiles is the evidence bundle for a judged run.
func (r *runner) bundleFiles(report verdict.Report, endUnix int64) (bundle.Files, error) {
	encoded, err := r.rec.EncodedHistograms()
	if err != nil {
		return bundle.Files{}, err
	}
	cfg := r.cfg
	rec := r.rec
	return bundle.Files{
		RunID:         cfg.RunID,
		Plan:          cfg.Plan,
		StartUnixNano: r.wallStart.UnixNano(),
		EndUnixNano:   endUnix,
		IntervalFiles: r.partial.files(),
		Intervals:     r.intervals,
		RunInfo: map[string]any{
			"exit_code":          report.ExitCode,
			"hard_end_unix_nano": r.hardEndUnix,
			"graceful_stop_nano": int64(r.grace),
			// The send window (start to the hard end, or the natural
			// finish before it) is what every rate is computed over;
			// drain is how long in-flight journeys ran on after it.
			"send_start_unix_nano": r.wallStart.UnixNano(),
			"send_end_unix_nano":   r.sendEndUnix,
			"send_window_nano":     r.sendEndUnix - r.wallStart.UnixNano(),
			"drain_nano":           r.drainNano,
			// setup_nano is how long setup hooks, data, secrets and
			// adapters took; a standalone run's clock starts after it.
			"setup_nano":           r.setupNano,
			"journeys_started":     r.started.Load(),
			"journeys_completed":   r.done.Load(),
			"journeys_failed":      r.failed.Load(),
			"journeys_interrupted": r.interrupted.Load(),
			"typhon_version":       cfg.Observe.Version,
		},
		WorkerIDs: []string{"local"},
		Counters:  rec.Counters(),
		Encoded:   encoded,
		Journeys: &evidencev0.JourneyOutcomes{
			JourneysStarted:     r.started.Load(),
			JourneysCompleted:   r.done.Load(),
			JourneysFailed:      r.failed.Load(),
			JourneysInterrupted: r.interrupted.Load(),
		},
		Validity:    report.Validity,
		Objectives:  report.Objectives,
		Environment: map[string]any{"go": "standalone", "hard_end_unix_nano": r.hardEndUnix},
		Shards:      map[string]any{"shard": cfg.ShardID, "count": cfg.ShardCount},
		Adapters:    r.adapterEvidence(),
		Samples:     []string{},
		Ambiguous:   []string{},
	}, nil
}

// adapterEvidence is adapters.json: the in-process adapters and every
// adapter the plan declared, with the binary digest it ran.
func (r *runner) adapterEvidence() map[string]any {
	out := map[string]any{"http": "builtin", "grpc": "builtin"}
	maps.Copy(out, r.sidecarEvidence)
	return out
}
