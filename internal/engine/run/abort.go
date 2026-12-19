package run

import (
	"fmt"
	"strings"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
	"google.golang.org/protobuf/proto"
)

// abortPlan is a copy of plan holding only its abortOnFail thresholds, or
// nil when it has none. Thresholds keep their metric ids, so the copy
// judges the same series as the full plan.
func abortPlan(plan *planv0.Plan) *planv0.Plan {
	var keep []*planv0.Threshold
	for _, th := range plan.GetThresholds() {
		if th.GetAbortOnFail() {
			keep = append(keep, th)
		}
	}
	if len(keep) == 0 {
		return nil
	}
	cp := proto.CloneOf(plan)
	cp.Thresholds = keep
	return cp
}

// checkAbort judges the abortOnFail thresholds past their grace on what
// has been recorded so far. The first failure stops the run: it records
// why and cancels the run's context, as the hard end would.
func (r *runner) checkAbort(now time.Time) {
	if r.abortOn == nil || r.thresholdAbort.Load() != nil {
		return
	}
	elapsed := now.Sub(r.wallStart)
	due := proto.CloneOf(r.abortOn)
	due.Thresholds = due.Thresholds[:0]
	for _, th := range r.abortOn.GetThresholds() {
		if elapsed >= time.Duration(th.GetAbortGraceNano()) {
			due.Thresholds = append(due.Thresholds, th)
		}
	}
	if len(due.Thresholds) == 0 {
		return
	}
	// Dense copies of the thresholds' series only: copying every series
	// every second cost ~196 KB a series.
	counters, hists := r.rec.Counters(), r.rec.HistogramsOf(verdict.HistogramSeries(due, nil))
	rep := verdict.Evaluate(verdict.Input{Plan: due, Counters: counters, Histograms: hists, Partial: true})
	for i := range rep.Objectives {
		o := &rep.Objectives[i]
		// A series with no samples yet has nothing to judge.
		if o.Passed || !hasSamples(o.MetricKey, counters, hists) {
			continue
		}
		reason := fmt.Sprintf("%s %s was %g, limit %s %g", o.MetricKey, o.Statistic, o.Observed, o.Comparison, o.Limit)
		if r.thresholdAbort.CompareAndSwap(nil, &reason) {
			if r.cfg.Status != nil {
				fmt.Fprintf(r.cfg.Status, "aborting at %s: threshold failed (abortOnFail): %s\n", elapsed.Round(time.Second), reason)
			}
			r.cancel()
		}
		return
	}
}

// abortReason is why an abortOnFail threshold stopped the run, or "".
func (r *runner) abortReason() string {
	if p := r.thresholdAbort.Load(); p != nil {
		return *p
	}
	return ""
}

// judgeAbort makes a run stopped by an abortOnFail threshold an objective
// failure (exit 1). Journeys cut off by the abort and arrivals never sent
// are the abort's doing, so the gates they trip do not make it invalid;
// any other failed gate still does.
func judgeAbort(report verdict.Report, reason string) verdict.Report {
	if reason == "" {
		return report
	}
	invalid := false
	for i := range report.Validity {
		v := &report.Validity[i]
		if !v.Passed && !verdict.AbortExcused(v.Signal) {
			invalid = true
		}
	}
	report.ObjectiveFail = true
	report.Invalid = invalid
	report.ExitCode = 1
	if invalid {
		report.ExitCode = 2
	}
	report.Validity = append(report.Validity, abortSignal())
	return report
}

// hasSamples reports whether anything was recorded under series: its
// histogram, or a counter it names or prefixes.
func hasSamples(series string, counters map[string]uint64, hists map[string]*hdr.Histogram) bool {
	if series == "" {
		return false
	}
	if h, ok := hists[series]; ok {
		return h != nil && h.TotalCount() > 0
	}
	for k, v := range counters {
		if v > 0 && (k == series || strings.HasPrefix(k, series+".")) {
			return true
		}
	}
	return false
}

// abortSignal records that a threshold stopped the run. It is informational
// (passed), so it never makes the verdict invalid on its own.
func abortSignal() evidencev0.ValidityRecord {
	return evidencev0.ValidityRecord{Signal: verdict.ThresholdAbortSignal, Observed: 1, Limit: 1, Comparison: "lte", Passed: true}
}
