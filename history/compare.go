package history

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	"github.com/dipjyotimetia/pulseforge/engine/verdict"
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
	if opt.Tolerance <= 0 {
		opt.Tolerance = 0.10
	}
	if opt.MinDelta <= 0 {
		opt.MinDelta = time.Millisecond
	}
	if opt.ErrorTolerance <= 0 {
		opt.ErrorTolerance = 0.01
	}
	var c Comparison
	add := func(regress bool, format string, args ...any) {
		line := fmt.Sprintf(format, args...)
		if regress {
			line += "  REGRESSION"
			c.Regression = true
		}
		c.Lines = append(c.Lines, line)
	}
	if baseline.Report.Invalid {
		c.Invalid = true
		c.Lines = append(c.Lines, "baseline run is invalid: its numbers cannot be compared")
	}
	if candidate.Report.Invalid {
		c.Invalid = true
		c.Lines = append(c.Lines, "candidate run is invalid: its numbers cannot be compared")
	}

	series := make([]string, 0, len(baseline.Histograms))
	for k := range baseline.Histograms {
		if strings.HasSuffix(k, "_nano") || strings.Contains(k, "_nano@") {
			series = append(series, k)
		}
	}
	sort.Strings(series)
	for _, k := range series {
		bh, ch := baseline.Histograms[k], candidate.Histograms[k]
		if bh == nil || bh.TotalCount() == 0 {
			continue
		}
		if ch == nil || ch.TotalCount() == 0 {
			add(k != "scheduler_lag_nano", "%s: no samples in the candidate", k)
			continue
		}
		for _, p := range comparedPercentiles {
			b, cv := bh.ValueAtPercentile(p.q), ch.ValueAtPercentile(p.q)
			change := 0.0
			if b > 0 {
				change = float64(cv-b) / float64(b)
			}
			regress := k != "scheduler_lag_nano" && change > opt.Tolerance && time.Duration(cv-b) > opt.MinDelta
			add(regress, "%s %s %s -> %s (%+.1f%%)", k, p.name, time.Duration(b), time.Duration(cv), 100*change)
		}
	}

	bRate, bOK := errorRate(baseline.Counters)
	cRate, cOK := errorRate(candidate.Counters)
	if bOK && cOK {
		add(cRate > bRate+opt.ErrorTolerance, "error rate %.2f%% -> %.2f%%", 100*bRate, 100*cRate)
	}
	if baseline.Duration > 0 && candidate.Duration > 0 && baseline.Counters["ops.total"] > 0 {
		bt := float64(baseline.Counters["ops.total"]) / baseline.Duration.Seconds()
		ct := float64(candidate.Counters["ops.total"]) / candidate.Duration.Seconds()
		add(ct < bt*(1-opt.Tolerance), "throughput %.1f/s -> %.1f/s (%+.1f%%)", bt, ct, 100*(ct-bt)/bt)
	}

	bObj := map[string]bool{}
	for i := range baseline.Report.Objectives {
		o := &baseline.Report.Objectives[i]
		bObj[o.GetMetricKey()+" "+o.GetStatistic()] = o.GetPassed()
	}
	for i := range candidate.Report.Objectives {
		o := &candidate.Report.Objectives[i]
		key := o.GetMetricKey() + " " + o.GetStatistic()
		if was, ok := bObj[key]; ok && was && !o.GetPassed() {
			add(true, "objective %s now fails (observed %g, limit %g)", key, o.GetObserved(), o.GetLimit())
		}
	}
	return c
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
