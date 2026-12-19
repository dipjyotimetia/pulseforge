package controller

import (
	"math"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
)

// workerOutlierAlpha is the chance, over a whole fleet of healthy workers,
// that at least one is still named an outlier by the per-worker rate and
// p99 gates: workerHealthValidity splits it over every worker and gate it
// judges (a Bonferroni correction), so the fleet's false-alarm rate does
// not grow with its size.
const workerOutlierAlpha = 0.001

// workerOutlierGates are the generator-health gates that are statistics
// over a sample (a rate, or a p99), judged per worker as outlier tests.
var workerOutlierGates = map[string]bool{
	"missed_arrival_rate": true,
	"p99_scheduler_lag":   true,
	"p99_queue_wait":      true,
}

// workerOutlier reports whether a worker that failed one of
// workerOutlierGates on its own sample is clearly worse than the gate
// allows, not a healthy worker's chance excess: the count of its samples
// over the gate is unlikely (probability below alpha) for a worker whose
// true share over the limit is the one the gate allows.
//
//   - missed_arrival_rate <= L: missed of scheduled, allowed share L.
//   - p99_<x> <= L: samples over L of all samples, allowed share 1%.
//
// A gate with another comparison, or an allowed share of 0, fails on any
// excess, as a standalone run would.
func workerOutlier(sig string, g verdict.Gate, c map[string]uint64, hists map[string]*hdr.Histogram, alpha float64) bool {
	if g.Comparison != "lte" && g.Comparison != "<=" {
		return true
	}
	var k, n uint64
	var p float64
	switch sig {
	case "missed_arrival_rate":
		k, n, p = c["missed"], c["scheduled"], g.Limit
	case "p99_scheduler_lag", "p99_queue_wait":
		series := "scheduler_lag_nano"
		if sig == "p99_queue_wait" {
			series = verdict.QueueWaitSeries
		}
		h := hists[series]
		if h == nil {
			return true
		}
		k, n, p = countOver(h, g.Limit), uint64(h.TotalCount()), 0.01
	default:
		return true
	}
	if p <= 0 || p >= 1 {
		return k > 0 && p < 1
	}
	return binomialTail(k, n, p) < alpha
}

// countOver is how many of h's values are certainly over limit (their
// bucket starts above it), the count verdict's small-sample rule uses.
func countOver(h *hdr.Histogram, limit float64) uint64 {
	var n uint64
	for _, b := range h.Distribution() {
		if float64(b.From) > limit {
			n += uint64(b.Count)
		}
	}
	return n
}

// binomialTail is P(X >= k) for X ~ Binomial(n, p), in log space so a
// worker's millions of samples neither overflow nor underflow. Its terms
// shrink geometrically past the mean, so the sum stops once they no longer
// change it.
func binomialTail(k, n uint64, p float64) float64 {
	if k == 0 {
		return 1
	}
	if k > n {
		return 0
	}
	if float64(k) <= float64(n)*p {
		// At or below the mean: not an outlier whatever the exact tail.
		return 1
	}
	nf, lp, lq := float64(n), math.Log(p), math.Log1p(-p)
	lgN, _ := math.Lgamma(nf + 1)
	logTerm := func(i float64) float64 {
		a, _ := math.Lgamma(i + 1)
		b, _ := math.Lgamma(nf - i + 1)
		return lgN - a - b + i*lp + (nf-i)*lq
	}
	first := logTerm(float64(k))
	sum := 1.0 // terms relative to the first
	term := 1.0
	for i := float64(k); i < nf; i++ {
		term *= (nf - i) / (i + 1) * p / (1 - p)
		sum += term
		if term < sum*1e-15 {
			break
		}
	}
	return math.Min(1, math.Exp(first+math.Log(sum)))
}
