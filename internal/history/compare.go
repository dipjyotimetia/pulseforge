package history

import (
	"fmt"
	"github.com/dipjyotimetia/typhon/internal/engine/record"
	"math"
	"slices"
	"strings"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

// Run is one run's results as a comparison reads them.
type Run struct {
	Report     verdict.Report
	Counters   map[string]uint64
	Histograms map[string]*hdr.Histogram
	Duration   time.Duration
}

// Options tunes what counts as a regression.
type Options struct {
	// Tolerance is the relative slack on latency and throughput: 0.10
	// lets p95 grow by 10% before it is a regression. Zero means 0.10.
	Tolerance float64
	// MinDelta is the absolute latency change below which nothing is a
	// regression, so microsecond noise on a fast endpoint is ignored.
	// Zero means 1ms.
	MinDelta time.Duration
	// ErrorTolerance is how far the error rate may rise, in absolute
	// terms: 0.01 allows one more percentage point. Zero means 0.01.
	ErrorTolerance float64
}

// Comparison is the outcome of comparing a candidate run with a baseline.
type Comparison struct {
	Lines []string
	// Regression is set when the candidate is slower, fails more, sends
	// less or fails an objective the baseline passed.
	Regression bool
	// Invalid is set when either run is invalid: its numbers cannot be
	// trusted, so the comparison means nothing.
	Invalid bool
}

// ExitCode is 2 for an invalid comparison, 1 for a regression, else 0.
func (c Comparison) ExitCode() int {
	switch {
	case c.Invalid:
		return 2
	case c.Regression:
		return 1
	}
	return 0
}

var comparedPercentiles = []struct {
	name string
	q    float64
}{{"p50", 50}, {"p95", 95}, {"p99", 99}}

// CompareRuns compares candidate with baseline: latency percentiles per
// metric, error rate, throughput and objective verdicts. Differences inside
// the tolerances are reported but are not regressions.
func CompareRuns(baseline, candidate Run, opt Options) Comparison {
	opt = opt.withDefaults()
	var c Comparison
	if baseline.Report.Invalid {
		c.Invalid = true
		c.Lines = append(c.Lines, "baseline run is invalid: its numbers cannot be compared")
	}
	if candidate.Report.Invalid {
		c.Invalid = true
		c.Lines = append(c.Lines, "candidate run is invalid: its numbers cannot be compared")
	}
	c.compareLatency(baseline.Histograms, candidate.Histograms, opt)
	c.compareErrorRate(baseline.Counters, candidate.Counters, opt)
	c.compareThroughput(baseline, candidate, opt)
	c.compareObjectives(baseline.Report.Objectives, candidate.Report.Objectives)
	return c
}

func (o Options) withDefaults() Options {
	if o.Tolerance <= 0 {
		o.Tolerance = 0.10
	}
	if o.MinDelta <= 0 {
		o.MinDelta = time.Millisecond
	}
	if o.ErrorTolerance <= 0 {
		o.ErrorTolerance = 0.01
	}
	return o
}

// add appends a line, marking it and the comparison when regress is set.
func (c *Comparison) add(regress bool, format string, args ...any) {
	line := fmt.Sprintf(format, args...)
	if regress {
		line += "  REGRESSION"
		c.Regression = true
	}
	c.Lines = append(c.Lines, line)
}

// latencySeries are the baseline's latency histogram keys, sorted.
func latencySeries(h map[string]*hdr.Histogram) []string {
	series := make([]string, 0, len(h))
	for k := range h {
		if strings.HasPrefix(k, record.OKPrefix) {
			continue
		}
		if strings.HasSuffix(k, "_nano") || strings.Contains(k, "_nano@") {
			series = append(series, k)
		}
	}
	slices.Sort(series)
	return series
}

// compareLatency compares each latency percentile the baseline has. The
// scheduler's own lag is reported but never a regression.
func (c *Comparison) compareLatency(baseline, candidate map[string]*hdr.Histogram, opt Options) {
	for _, k := range latencySeries(baseline) {
		bh, ch := baseline[k], candidate[k]
		if bh == nil || bh.TotalCount() == 0 {
			continue
		}
		counts := k != "scheduler_lag_nano" && k != "queue_wait_nano"
		if ch == nil || ch.TotalCount() == 0 {
			c.add(counts, "%s: no samples in the candidate", k)
			continue
		}
		for _, p := range comparedPercentiles {
			b, cv := bh.ValueAtPercentile(p.q), ch.ValueAtPercentile(p.q)
			if b == 0 && cv > 0 {
				c.add(counts && time.Duration(cv) > opt.MinDelta, "%s %s 0s -> %s (no relative baseline)", k, p.name, time.Duration(cv))
				continue
			}
			change := 0.0
			if b > 0 {
				change = float64(cv-b) / float64(b)
			}
			regress := counts && change > opt.Tolerance && time.Duration(cv-b) > opt.MinDelta
			c.add(regress, "%s %s %s -> %s (%+.1f%%)", k, p.name, time.Duration(b), time.Duration(cv), 100*change)
		}
	}
}

func (c *Comparison) compareErrorRate(baseline, candidate map[string]uint64, opt Options) {
	bRate, bOK := errorRate(baseline)
	cRate, cOK := errorRate(candidate)
	if bOK && cOK {
		c.add(cRate > bRate+opt.ErrorTolerance, "error rate %.2f%% -> %.2f%%", 100*bRate, 100*cRate)
	}
}

func (c *Comparison) compareThroughput(baseline, candidate Run, opt Options) {
	if baseline.Duration <= 0 || candidate.Duration <= 0 || baseline.Counters["ops.total"] == 0 {
		return
	}
	bt := float64(baseline.Counters["ops.total"]) / baseline.Duration.Seconds()
	ct := float64(candidate.Counters["ops.total"]) / candidate.Duration.Seconds()
	c.add(ct < bt*(1-opt.Tolerance), "throughput %.1f/s -> %.1f/s (%+.1f%%)", bt, ct, 100*(ct-bt)/bt)
}

// compareObjectives flags each objective the baseline passed and the
// candidate fails.
func (c *Comparison) compareObjectives(baseline, candidate []evidencev0.ObjectiveRecord) {
	passed := map[string]bool{}
	for i := range baseline {
		o := &baseline[i]
		passed[o.GetMetricKey()+" "+o.GetStatistic()] = o.GetPassed()
	}
	for i := range candidate {
		o := &candidate[i]
		key := o.GetMetricKey() + " " + o.GetStatistic()
		if was, ok := passed[key]; ok && was && !o.GetPassed() {
			c.add(true, "objective %s now fails (observed %g, limit %g)", key, o.GetObserved(), o.GetLimit())
		}
	}
}

func errorRate(c map[string]uint64) (float64, bool) {
	total := c["ops.total"]
	if total == 0 {
		return 0, false
	}
	r := float64(c["ops.failed"]) / float64(total)
	if math.IsNaN(r) {
		return 0, false
	}
	return r, true
}
