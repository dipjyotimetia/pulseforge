package cli

import (
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/engine/run"
	"github.com/dipjyotimetia/pulseforge/history"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
)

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
	if lines := breakdown(c, "ops.failed."); len(lines) > 0 {
		fmt.Fprintf(w, "failures     %s\n", strings.Join(lines, ", "))
	}
	if lines := breakdown(c, "ops.status."); len(lines) > 0 {
		fmt.Fprintf(w, "status       %s\n", strings.Join(lines, ", "))
	}
	keys := make([]string, 0, len(s.Histograms))
	for k := range s.Histograms {
		keys = append(keys, k)
	}
	sort.Strings(keys)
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
	sort.Strings(out)
	return out
}

func d(ns int64) string { return time.Duration(ns).Round(time.Microsecond).String() }

// appendHistory records a run in DIR/history.jsonl for `history list`.
func appendHistory(dir string, plan *planv0.Plan, s run.Summary) error {
	digest, err := canonical.DigestHex(plan)
	if err != nil {
		digest = ""
	}
	var p99 int64
	keys := make([]string, 0, len(s.Histograms))
	for k := range s.Histograms {
		if k != "scheduler_lag_nano" {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	if len(keys) > 0 && s.Histograms[keys[0]] != nil {
		p99 = s.Histograms[keys[0]].ValueAtPercentile(99)
	}
	return history.Append(dir, history.Record{
		RunID:      runIDOf(s),
		AtUnixNano: time.Now().UnixNano(),
		PlanDigest: digest,
		ExitCode:   s.ExitCode,
		P99Nanos:   p99,
		Counters:   s.Counters,
	})
}

func runIDOf(s run.Summary) string {
	if s.RunID != "" {
		return s.RunID
	}
	return s.BundleDir
}
