package export

import (
	"math"
	"testing"
)

// histogramQuantile is Prometheus' histogram_quantile on cumulative
// fractions at bounds: linear interpolation inside the bucket holding q.
func histogramQuantile(q float64, bounds, cum []float64) float64 {
	lo, prev := 0.0, 0.0
	for i, b := range bounds {
		if cum[i] >= q {
			return lo + (b-lo)*(q-prev)/(cum[i]-prev)
		}
		lo, prev = b, cum[i]
	}
	return bounds[len(bounds)-1]
}

// TestDurationBucketsQuantileError guards how far Grafana's percentiles,
// estimated from the request-duration buckets, can sit from the exact ones
// in the evidence. Latencies are lognormal with medians from 1ms to 2s and
// p99/median spreads from 1.3x to 8x; the cumulative fractions are exact
// (the lognormal CDF), so only the bucket layout contributes error.
func TestDurationBucketsQuantileError(t *testing.T) {
	var sum, worst float64
	var n int
	for _, median := range []float64{0.001, 0.002, 0.004, 0.006, 0.012, 0.02, 0.03, 0.045, 0.06, 0.09, 0.15, 0.3, 0.6, 1.2, 2} {
		for _, spread := range []float64{1.3, 2, 3.5, 8} {
			sigma := math.Log(spread) / 2.3263478740408408
			cdf := func(x float64) float64 {
				return 0.5 * math.Erfc(-(math.Log(x)-math.Log(median))/(sigma*math.Sqrt2))
			}
			cum := make([]float64, len(DurationBuckets))
			for i, b := range DurationBuckets {
				cum[i] = cdf(b)
			}
			for _, q := range []float64{0.5, 0.9, 0.95, 0.99} {
				z := math.Sqrt2 * math.Erfinv(2*q-1)
				truth := median * math.Exp(sigma*z)
				rel := math.Abs(histogramQuantile(q, DurationBuckets, cum)-truth) / truth
				sum += rel
				n++
				if rel > worst {
					worst = rel
				}
				if rel > 0.25 {
					t.Errorf("median %gs spread %gx q%g: estimate off by %.1f%%", median, spread, q, 100*rel)
				}
			}
		}
	}
	if mean := sum / float64(n); mean > 0.04 {
		t.Errorf("mean error %.1f%%, want under 4%%", 100*mean)
	}
	t.Logf("mean error %.2f%%, worst %.1f%% over %d cases", 100*sum/float64(n), 100*worst, n)
}
