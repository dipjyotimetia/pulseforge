package verdict

import (
	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
)

// ThresholdAbortSignal is the informational validity record of a run an
// abortOnFail threshold stopped.
const ThresholdAbortSignal = "threshold_abort"

// AbortExcused reports whether a failed validity signal is the doing of an
// abortOnFail threshold that stopped the run: journeys it cut off and
// arrivals it never sent. Such a failure does not make the run invalid.
func AbortExcused(signal string) bool {
	return signal == "interrupted_journey_rate" || signal == "missed_arrival_rate"
}

// HasThresholdAbort reports whether the records hold a threshold_abort.
func HasThresholdAbort(val []evidencev0.ValidityRecord) bool {
	for i := range val {
		if val[i].GetSignal() == ThresholdAbortSignal {
			return true
		}
	}
	return false
}

// FromRecords rebuilds a run's verdict from its validity and objective
// records and, when the run recorded one, its exit code. Every reader of a
// bundle (run.LoadSummary, summary.LoadVerdict, summary.json) uses it, so
// they agree:
//
//   - a failed validity record makes the run invalid (exit 2), except the
//     signals an abortOnFail threshold excuses (AbortExcused) when one
//     stopped the run;
//   - a failed objective record, or a threshold_abort, is an objective
//     failure (exit 1);
//   - the recorded exit code is authoritative and records can only make
//     it worse; exit 1 with no objective failure is failed journeys
//     (JourneyFail).
func FromRecords(val []evidencev0.ValidityRecord, obj []evidencev0.ObjectiveRecord, recorded *int) Report {
	rep := Report{Validity: val, Objectives: obj}
	abort := HasThresholdAbort(val)
	for i := range val {
		if !val[i].GetPassed() && !(abort && AbortExcused(val[i].GetSignal())) {
			rep.Invalid = true
		}
	}
	for i := range obj {
		if !obj[i].GetPassed() {
			rep.ObjectiveFail = true
		}
	}
	if abort {
		rep.ObjectiveFail = true
	}
	switch {
	case rep.Invalid:
		rep.ExitCode = 2
	case rep.ObjectiveFail:
		rep.ExitCode = 1
	}
	if recorded != nil && *recorded > rep.ExitCode {
		rep.ExitCode = *recorded
	}
	if rep.ExitCode == 2 {
		rep.Invalid = true
	}
	if rep.ExitCode == 1 && !rep.ObjectiveFail {
		rep.JourneyFail = true
	}
	if rep.ExitCode == 2 {
		// An invalid run's objectives and journeys are not judged.
		rep.JourneyFail = false
	}
	return rep
}

// HistogramSeries reports whether Evaluate may read series from
// Input.Histograms for plan and gates: a threshold's series (or its
// windowed series) or a gate's (scheduler lag, queue wait). Callers that
// hold sparse histograms build dense copies of only these.
func HistogramSeries(plan *planv0.Plan, gates map[string]Gate) func(string) bool {
	need := map[string]bool{}
	if _, ok := gates["p99_scheduler_lag"]; ok {
		need["scheduler_lag_nano"] = true
	}
	if _, ok := gates["p99_queue_wait"]; ok {
		need[QueueWaitSeries] = true
	}
	for _, th := range plan.GetThresholds() {
		if th == nil {
			continue
		}
		if key, ok := metricKey(plan, th.GetMetricId()); ok {
			need[SeriesName(key, th.GetWindow())] = true
		}
	}
	return func(s string) bool { return need[s] }
}
