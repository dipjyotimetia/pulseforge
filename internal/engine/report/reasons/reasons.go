// Package reasons explains a run's verdict: the ordered list of everything
// that made it INVALID or FAIL (and what merely deserves a warning), each
// with the observed value and the limit. The HTML report, summary.json and
// the terminal summary all print the same list.
package reasons

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/report/humanize"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

// Severity orders reasons: invalid first, then errors, failures, warnings.
type Severity string

const (
	Invalid Severity = "invalid"
	Error   Severity = "error"
	Fail    Severity = "fail"
	Warn    Severity = "warn"
)

func (s Severity) rank() int {
	switch s {
	case Invalid:
		return 0
	case Error:
		return 1
	case Fail:
		return 2
	}
	return 3
}

// Kinds of reason.
const (
	KindValidity    = "validity"
	KindToolError   = "tool_error"
	KindObjective   = "objective"
	KindJourneys    = "journeys"
	KindInterrupted = "interrupted"
	KindFailover    = "failover"
	KindWorker      = "missing_worker"
	KindUnexplained = "unexplained"
)

// Reason is one cause of the verdict.
type Reason struct {
	Kind     string   `json:"kind"`
	Severity Severity `json:"severity"`
	// Message is a complete human sentence.
	Message string `json:"message"`
	// Subject is the validity signal, metric key or step it is about.
	Subject    string   `json:"subject,omitempty"`
	Statistic  string   `json:"statistic,omitempty"`
	Observed   *float64 `json:"observed,omitempty"`
	Limit      *float64 `json:"limit,omitempty"`
	Comparison string   `json:"comparison,omitempty"`
	// Count is how many journeys, workers or failovers it concerns.
	Count uint64 `json:"count,omitempty"`
}

// Input is what Compute reads. Journey totals may be zero, in which case
// they are derived from the journeys.<scenario>.* counters.
type Input struct {
	ExitCode            int
	Validity            []evidencev0.ValidityRecord
	Objectives          []evidencev0.ObjectiveRecord
	Counters            map[string]uint64
	JourneysStarted     uint64
	JourneysFailed      uint64
	JourneysInterrupted uint64
	Failovers           int
	// MissingWorkers are fleet workers whose evidence was not merged.
	MissingWorkers []string
}

// Compute lists the reasons for the verdict, most severe first. A passing
// run may still have warnings (interrupted journeys, failovers).
func Compute(in Input) []Reason {
	var out []Reason
	for i := range in.Validity {
		v := &in.Validity[i]
		if v.GetPassed() {
			continue
		}
		u := humanize.SignalUnit(v.GetSignal())
		obs, lim := v.GetObserved(), v.GetLimit()
		out = append(out, Reason{
			Kind: KindValidity, Severity: Invalid, Subject: v.GetSignal(),
			Observed: &obs, Limit: &lim, Comparison: v.GetComparison(),
			Message: fmt.Sprintf("%s was %s, limit %s %s: %s%s",
				humanize.SignalLabel(v.GetSignal()), humanize.FormatUnit(u, obs), humanize.CmpSymbol(v.GetComparison()), humanize.FormatUnit(u, lim), signalMeaning(v.GetSignal()), SignalHint(v.GetSignal())),
		})
	}
	for _, id := range in.MissingWorkers {
		out = append(out, Reason{Kind: KindWorker, Severity: Invalid, Subject: id, Count: 1,
			Message: fmt.Sprintf("Worker %s uploaded no evidence, so its share of the load is missing.", id)})
	}
	if in.ExitCode == 3 {
		out = append(out, Reason{Kind: KindToolError, Severity: Error,
			Message: "A threshold could not be evaluated or the tool failed (exit 3)."})
	}
	for i := range in.Objectives {
		o := &in.Objectives[i]
		if o.GetPassed() {
			continue
		}
		u := humanize.StatisticUnit(o.GetStatistic())
		obs, lim := o.GetObserved(), o.GetLimit()
		name := humanize.Series(o.GetMetricKey())
		if name == "" {
			name = fmt.Sprintf("threshold %d", o.GetThresholdId())
		}
		obsText := humanize.FormatUnit(u, obs)
		if obs == 0 && u == humanize.UnitNanos && o.GetMetricKey() != "" {
			obsText = "no samples"
		}
		suffix := "."
		if verdict.NoSuccesses(o.GetStatistic(), o.GetMetricKey(), in.Counters) && compareOK(o.GetComparison(), obs, lim) {
			suffix = ", but every request failed, so it timed failures only: a latency objective needs successful requests."
		}
		out = append(out, Reason{
			Kind: KindObjective, Severity: Fail, Subject: o.GetMetricKey(), Statistic: o.GetStatistic(),
			Observed: &obs, Limit: &lim, Comparison: o.GetComparison(),
			Message: fmt.Sprintf("%s %s was %s, limit %s %s%s", name, humanize.StatLabel(o.GetStatistic()), obsText,
				humanize.CmpSymbol(o.GetComparison()), humanize.FormatUnit(u, lim), suffix),
		})
	}
	j := journeyTotals(in)
	if j.failed > 0 {
		sev := Warn
		if in.ExitCode == 1 || in.ExitCode == 2 {
			// Failed journeys fail the run (exit 1); under an invalid
			// verdict they still count against it.
			sev = Fail
		}
		msg := humanize.Plural(j.failed, "journey", "journeys") + " failed"
		if j.started > 0 {
			msg += " (" + humanize.Pct(float64(j.failed)/float64(j.started)) + " of " + humanize.Group(int64(j.started)) + ")"
		}
		subject := ""
		if top, ok := TopFailure(in.Counters); ok {
			subject = top.Step
			msg += "; most often " + top.Reason
			if top.Step != "" {
				msg += " at " + top.Step
			}
			msg += " (" + humanize.Group(int64(top.Count)) + ")"
		}
		out = append(out, Reason{Kind: KindJourneys, Severity: sev, Subject: subject, Count: j.failed, Message: msg + "."})
	}
	if j.interrupted > 0 {
		out = append(out, Reason{Kind: KindInterrupted, Severity: Warn, Count: j.interrupted,
			Message: interruptedMessage(j.interrupted, in)})
	}
	if in.Failovers > 0 {
		out = append(out, Reason{Kind: KindFailover, Severity: Warn, Count: uint64(in.Failovers),
			Message: humanize.Plural(uint64(in.Failovers), "worker failed", "workers failed") + " over to a replacement during the run."})
	}
	slices.SortStableFunc(out, func(a, b Reason) int { return cmp.Compare(a.Severity.rank(), b.Severity.rank()) })
	if in.ExitCode != 0 && !explains(out, in.ExitCode) {
		out = append(out, Reason{Kind: KindUnexplained, Severity: severityFor(in.ExitCode),
			Message: fmt.Sprintf("The run exited %d, but the evidence records no failed objective, validity signal or journey.", in.ExitCode)})
	}
	return out
}

// signalMeaning is what a failed validity signal says about the run.
func signalMeaning(signal string) string {
	if signal == "interrupted_journey_rate" {
		return "the target left requests unanswered until the run ended, so how they would have ended is unknown."
	}
	return "the generator did not deliver the load it promised."
}

// stopSignals are the validity records of a run stopped before its hard
// end: whatever it cut off, it cut early.
var stopSignals = []string{"threshold_abort", "overload_abort", "run_interrupted"}

// interruptedMessage explains journeys the run's end cut off: when (at the
// hard end, or when the run was stopped early) and what became of the
// requests they had in flight.
func interruptedMessage(n uint64, in Input) string {
	when := "at the hard end"
	for i := range in.Validity {
		if slices.Contains(stopSignals, in.Validity[i].GetSignal()) {
			when = "when the run was stopped early"
			break
		}
	}
	msg := humanize.Plural(n, "journey was", "journeys were") + " cut off " + when + " (not counted as failed journeys"
	if k := in.Counters["ops.failed.cut_off"]; k > 0 {
		msg += "; " + humanize.Plural(k, "request", "requests") + " left unanswered through the graceful stop count as cut_off errors"
	}
	if k := in.Counters["ops.cut_off"]; k > 0 {
		msg += "; " + humanize.Plural(k, "request", "requests") + " still in flight at the end are reported apart, not counted as requests"
	}
	return msg + ")."
}

// compareOK reports whether observed meets limit under cmp.
func compareOK(cmp string, observed, limit float64) bool {
	switch cmp {
	case "lte":
		return observed <= limit
	case "lt":
		return observed < limit
	case "gte":
		return observed >= limit
	case "gt":
		return observed > limit
	}
	return false
}

// signalHints say what to change when a validity signal fails, for the
// signals whose fix is not obvious from their name.
var signalHints = map[string]string{
	"p99_queue_wait": "Arrivals queued for a free executor, so the target saw less than the planned rate. " +
		"The pool reached its limit or the generator is short of CPU: raise --executors (or drop it for the elastic pool), " +
		"set the scenario's inFlight to the concurrency the rate needs (rate x latency), or spread the load over more workers, and run again.",
	"no_load_offered": "The plan intended load but no arrival or iteration was offered before the hard end. " +
		"Check that setup (hooks, data loading) does not take the whole run, or lengthen hardEnd.",
	"p99_scheduler_lag": "The scheduler's own thread ran late; give the generator more CPU or spread the load over more workers.",
	"generator_resource_faults": "Requests failed because this machine ran out of open files or local ports, not because the target failed. " +
		"Raise the open-files limit (ulimit -n), widen net.ipv4.ip_local_port_range, set the http adapter's localAddrs, or spread the load over more workers.",
}

// SignalHint is the fix for a failed validity signal, with a leading
// space, or "" when there is none.
func SignalHint(sig string) string {
	if h, ok := signalHints[sig]; ok {
		return " " + h
	}
	return ""
}

func severityFor(exit int) Severity {
	switch exit {
	case 1:
		return Fail
	case 2:
		return Invalid
	}
	return Error
}

// explains reports whether the reasons account for the exit code.
func explains(rs []Reason, exit int) bool {
	want := severityFor(exit)
	for _, r := range rs {
		if r.Severity == want {
			return true
		}
	}
	return false
}

type totals struct{ started, failed, interrupted uint64 }

func journeyTotals(in Input) totals {
	t := totals{in.JourneysStarted, in.JourneysFailed, in.JourneysInterrupted}
	var done, failed, intr uint64
	for k, v := range in.Counters {
		rest, ok := strings.CutPrefix(k, "journeys.")
		if !ok {
			continue
		}
		switch {
		case strings.HasSuffix(rest, ".completed"):
			done += v
		case strings.HasSuffix(rest, ".failed"):
			failed += v
		case strings.HasSuffix(rest, ".interrupted"):
			intr += v
		}
	}
	if t.failed == 0 {
		t.failed = failed
	}
	if t.interrupted == 0 {
		t.interrupted = max(intr, in.Counters["interrupted"])
	}
	if t.started == 0 {
		t.started = done + failed + intr
		if s := in.Counters["started"]; s > t.started {
			t.started = s
		}
	}
	return t
}

// Failure is one journey-failure counter: a reason, optionally at a step.
type Failure struct {
	Reason, Step string
	Count        uint64
}

// Failures lists journey.failed.<reason>[@<step>] counters, largest first.
// Totals (no step) and per-step entries are both returned.
func Failures(c map[string]uint64) []Failure {
	var out []Failure
	for k, v := range c {
		rest, ok := strings.CutPrefix(k, "journey.failed.")
		if !ok || rest == "" || v == 0 {
			continue
		}
		r, s, _ := strings.Cut(rest, "@")
		out = append(out, Failure{Reason: r, Step: s, Count: v})
	}
	slices.SortFunc(out, func(a, b Failure) int {
		return cmp.Or(
			cmp.Compare(b.Count, a.Count),
			strings.Compare(a.Reason, b.Reason),
			strings.Compare(a.Step, b.Step),
		)
	})
	return out
}

// TopFailure is the most frequent failure at a step, or the most frequent
// reason when no step is recorded.
func TopFailure(c map[string]uint64) (Failure, bool) {
	fs := Failures(c)
	for _, f := range fs {
		if f.Step != "" {
			return f, true
		}
	}
	if len(fs) > 0 {
		return fs[0], true
	}
	return Failure{}, false
}
