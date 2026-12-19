package cli

import (
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"github.com/dipjyotimetia/typhon/internal/engine/report"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"github.com/dipjyotimetia/typhon/internal/engine/summary"
	"github.com/dipjyotimetia/typhon/internal/history"
)

// printRunSummary prints the end-of-run summary from the evidence in dir:
// the report's grouped text summary, or the short form when the evidence
// cannot be read.
func printRunSummary(w io.Writer, dir string, s run.Summary, apdexT time.Duration) {
	if dir != "" {
		if err := report.WriteTextDir(dir, w, report.TextOptions{Color: colorFor(w), ApdexT: apdexT}); err == nil {
			return
		}
	}
	writeHuman(w, s)
}

// writeHuman prints a short, readable account of a run: requests,
// throughput, failures by class and status, and latency per metric.
func writeHuman(w io.Writer, s run.Summary) {
	c := s.Counters
	fmt.Fprintln(w, "")
	verdictWord := map[int]string{0: "PASS", 1: "FAIL (objective or journeys)", 2: "INVALID (the evidence cannot vouch for the load; see the invalid lines)", 3: "ERROR"}[s.ExitCode]
	fmt.Fprintf(w, "verdict      %s\n", verdictWord)
	fmt.Fprintf(w, "journeys     %d started, %d completed, %d failed, %d interrupted\n",
		s.Dispatched, s.Completed, s.Failed, s.Interrupted)
	total, failed := c["ops.total"], c["ops.failed"]
	rate := 0.0
	if s.Duration > 0 {
		rate = float64(total) / s.Duration.Seconds()
	}
	errPct := 0.0
	if total > 0 {
		errPct = 100 * float64(failed) / float64(total)
	}
	fmt.Fprintf(w, "requests     %d in %s (%.1f/s), %d failed (%.2f%%)\n", total, s.Duration.Round(time.Millisecond), rate, failed, errPct)
	if c["missed"] > 0 || c["arrivals.truncated"] > 0 {
		fmt.Fprintf(w, "arrivals     %d scheduled, %d missed, %d never scheduled (budget)\n", c["scheduled"], c["missed"], c["arrivals.truncated"])
	}
	if planned := c["vu_iterations_planned"]; planned > 0 {
		left := min(c["vu_iterations_not_run"], planned)
		fmt.Fprintf(w, "iterations   capped users ran %d of %d planned", planned-left, planned)
		if left > 0 {
			fmt.Fprintf(w, " (%d never started)", left)
		}
		fmt.Fprintln(w)
	}
	if v := c["arrivals.beyond_end"]; v > 0 {
		fmt.Fprintf(w, "profile      cut short by the run's end: %d designed arrivals never scheduled\n", v)
	}
	if lines := breakdown(c, "ops.failed."); len(lines) > 0 {
		fmt.Fprintf(w, "op errors    %s\n", strings.Join(lines, ", "))
	}
	writeFailures(w, c)
	writeChecks(w, c)
	if lines := breakdown(c, "ops.status."); len(lines) > 0 {
		fmt.Fprintf(w, "status       %s\n", strings.Join(lines, ", "))
	}
	keys := make([]string, 0, len(s.Histograms))
	for k := range s.Histograms {
		// Per-step phases (phase_nano:<phase>:<scenario>.<step>) would add
		// a line per phase and step; the run-wide phase lines stay.
		if strings.HasPrefix(k, "phase_nano:") && strings.Count(k, ":") > 1 {
			continue
		}
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		h := s.Histograms[k]
		if h == nil || h.TotalCount() == 0 {
			continue
		}
		fmt.Fprintf(w, "%-12s n=%d p50=%s p90=%s p95=%s p99=%s max=%s\n", k, h.TotalCount(),
			d(h.ValueAtPercentile(50)), d(h.ValueAtPercentile(90)), d(h.ValueAtPercentile(95)),
			d(h.ValueAtPercentile(99)), d(h.Max()))
	}
	for i := range s.Report.Validity {
		v := &s.Report.Validity[i]
		if !v.GetPassed() {
			fmt.Fprintf(w, "invalid      %s observed %g, limit %s %g\n", v.GetSignal(), v.GetObserved(), v.GetComparison(), v.GetLimit())
		}
	}
	for i := range s.Report.Objectives {
		o := &s.Report.Objectives[i]
		if !o.GetPassed() {
			fmt.Fprintf(w, "failed       %s %s observed %g, limit %s %g\n", o.GetMetricKey(), o.GetStatistic(), o.GetObserved(), o.GetComparison(), o.GetLimit())
		}
	}
}

func breakdown(c map[string]uint64, prefix string) []string {
	var out []string
	for k, v := range c {
		if name, ok := strings.CutPrefix(k, prefix); ok && name != "" {
			out = append(out, fmt.Sprintf("%s=%d", name, v))
		}
	}
	slices.Sort(out)
	return out
}

func d(ns int64) string { return time.Duration(ns).Round(time.Microsecond).String() }

// historySeries reports whether histogram key k is a plan metric that
// history records: not the scheduler's own lag, and not a derived series
// such as journey_nano:<scenario>, whose keys carry ':' or '@'. A journey
// spans every step, so counting it would make the record's worst p99 the
// journey time rather than the slowest step.
func historySeries(k string) bool {
	return k != "scheduler_lag_nano" && k != "queue_wait_nano" && !strings.ContainsAny(k, ":@")
}

// appendHistory records a run in DIR/history.jsonl for `history list`:
// each plan metric's p50/p95/p99, count, errors and rate, the plan name,
// the verdict and when the run started.
func appendHistory(dir string, plan *planv0.Plan, s run.Summary) error {
	digest, err := canonical.DigestHex(plan)
	if err != nil {
		digest = ""
	}
	metrics := map[string]history.MetricStats{}
	secs := s.Duration.Seconds()
	for k, h := range s.Histograms {
		if !historySeries(k) || h == nil || h.TotalCount() == 0 {
			continue
		}
		m := history.MetricStats{
			P50Nanos: h.ValueAtPercentile(50),
			P95Nanos: h.ValueAtPercentile(95),
			P99Nanos: h.ValueAtPercentile(99),
			Count:    uint64(h.TotalCount()),
			Errors:   s.Counters[k+".errors"],
		}
		if n := s.Counters[k+".total"]; n > m.Count {
			m.Count = n
		}
		if secs > 0 {
			m.RatePerS = float64(m.Count) / secs
		}
		metrics[k] = m
	}
	for k := range summary.CounterMetrics(s.Counters) {
		if _, ok := metrics[k]; ok || !historySeries(k) {
			continue
		}
		m := history.MetricStats{NoSamples: true, Count: s.Counters[k+".total"], Errors: s.Counters[k+".errors"]}
		if secs > 0 {
			m.RatePerS = float64(m.Count) / secs
		}
		metrics[k] = m
	}
	at := s.StartedAt
	if at.IsZero() {
		at = time.Now()
	}
	return history.Append(dir, history.Record{
		RunID:      runIDOf(s),
		AtUnixNano: at.UnixNano(),
		PlanDigest: digest,
		ExitCode:   s.ExitCode,
		P99Nanos:   history.WorstP99(metrics),
		Counters:   s.Counters,
		Scenario:   plan.GetHeader().GetName(),
		Verdict:    summary.VerdictWord(s.ExitCode),
		Metrics:    metrics,
		RateWindow: rateWindow(s),
	})
}

// rateWindow is the history record's RateWindow for a run summary.
func rateWindow(s run.Summary) string {
	if s.CollectionWindow {
		return ""
	}
	return history.RateWindowSend
}

// listHistory prints DIR/history.jsonl for people: one line per run (time,
// run id, verdict, plan) and one indented line per metric in readable
// units. A missing DIR is an error (exit 3), not an empty history.
func listHistory(w io.Writer, dir string) error {
	recs, err := history.List(dir)
	if err != nil {
		return &ExitError{Code: 3, Err: fmt.Errorf("history: %w", err)}
	}
	if len(recs) == 0 {
		fmt.Fprintln(w, "empty")
		return nil
	}
	for _, rec := range recs {
		verdict := rec.Verdict
		if verdict == "" {
			verdict = summary.VerdictWord(rec.ExitCode)
		}
		name := rec.Scenario
		if name == "" && len(rec.PlanDigest) >= 12 {
			name = "plan " + rec.PlanDigest[:12]
		}
		at := time.Unix(0, rec.AtUnixNano).UTC().Format("2006-01-02 15:04:05Z")
		total, failed := rec.Counters["ops.total"], rec.Counters["ops.failed"]
		fmt.Fprintf(w, "%s  %-8s %s  %s  requests=%d errors=%d\n", at, verdict, rec.RunID, name, total, failed)
		keys := make([]string, 0, len(rec.Metrics))
		for k := range rec.Metrics {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			m := rec.Metrics[k]
			if m.NoSamples {
				fmt.Fprintf(w, "    %-32s no latency samples  %.1f/s  n=%d errors=%d\n", k, m.RatePerS, m.Count, m.Errors)
				continue
			}
			fmt.Fprintf(w, "    %-32s p50=%s p95=%s p99=%s  %.1f/s  n=%d errors=%d\n",
				k, human(m.P50Nanos), human(m.P95Nanos), human(m.P99Nanos), m.RatePerS, m.Count, m.Errors)
		}
		if len(keys) == 0 && rec.P99Nanos > 0 {
			fmt.Fprintf(w, "    p99=%s\n", human(rec.P99Nanos))
		}
		if len(keys) > 0 && rec.RateWindow != history.RateWindowSend && mixedWindows(recs) {
			// Records from before send windows have rates over the
			// collection window, so they read lower than newer ones.
			fmt.Fprintln(w, "    (rates over the collection window, graceful drain included: not comparable with send-window rates)")
		}
	}
	return nil
}

// mixedWindows reports whether recs hold rates over both kinds of window.
func mixedWindows(recs []history.Record) bool {
	var send, other bool
	for _, r := range recs {
		if len(r.Metrics) == 0 {
			continue
		}
		if r.RateWindow == history.RateWindowSend {
			send = true
		} else {
			other = true
		}
	}
	return send && other
}

// human renders nanoseconds with a unit people read: 850us, 12.3ms, 1.25s.
func human(ns int64) string {
	d := time.Duration(ns)
	switch {
	case d >= time.Second:
		return fmt.Sprintf("%.2fs", d.Seconds())
	case d >= time.Millisecond:
		return fmt.Sprintf("%.1fms", float64(d)/float64(time.Millisecond))
	case d >= time.Microsecond:
		return fmt.Sprintf("%dus", d/time.Microsecond)
	}
	return fmt.Sprintf("%dns", ns)
}

func runIDOf(s run.Summary) string {
	if s.RunID != "" {
		return s.RunID
	}
	return s.BundleDir
}
