package report

import (
	"math"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
)

// The percentile spectrum is HdrHistogram's classic plot: latency against
// percentile on an x axis of log10(1/(1-q)), so 90%, 99%, 99.9%, 99.99%
// and 99.999% are evenly spaced and the tail gets as much room as the body.

// spectrumMaxX is the right edge of the spectrum axis: 99.999%.
const spectrumMaxX = 5.0

// spectrumX maps a percentile (0..100) onto the spectrum axis.
func spectrumX(p float64) float64 {
	q := p / 100
	if q >= 1 {
		return math.Inf(1)
	}
	return math.Log10(1 / (1 - q))
}

// spectrumP maps a spectrum x back to a percentile (0..100).
func spectrumP(x float64) float64 { return 100 * (1 - math.Pow(10, -x)) }

// spectrumPoints samples h along the spectrum axis, in milliseconds. The
// curve stops where the histogram runs out of samples: past 1-1/n the
// value is the maximum, and drawing further would invent resolution. The
// maximum itself (percentile 100) has no place on this axis; the chart
// marks it separately.
func spectrumPoints(h *hdr.Histogram, steps int) []point {
	if h == nil || h.TotalCount() == 0 || steps < 2 {
		return nil
	}
	n := float64(h.TotalCount())
	end := math.Min(spectrumMaxX, math.Log10(n))
	if end <= 0 {
		return []point{{0, float64(h.Max()) / 1e6}}
	}
	out := make([]point, 0, steps+1)
	for i := 0; i <= steps; i++ {
		x := end * float64(i) / float64(steps)
		out = append(out, point{x, float64(h.ValueAtPercentile(spectrumP(x))) / 1e6})
	}
	return out
}

// bin is one bar of a latency histogram, bounds in milliseconds.
type bin struct {
	From, To float64
	Count    int64
}

// latencyBins groups h into about n log-spaced bins between its minimum
// and maximum, so a heavy tail and a tight body both stay visible.
func latencyBins(h *hdr.Histogram, n int) []bin {
	if h == nil || h.TotalCount() == 0 || n < 1 {
		return nil
	}
	lo := math.Max(float64(h.Min()), 1000) // 1µs floor keeps log finite
	hi := math.Max(float64(h.Max()), lo*1.001)
	ratio := math.Pow(hi/lo, 1/float64(n))
	bins := make([]bin, n)
	for i := range bins {
		bins[i] = bin{From: lo * math.Pow(ratio, float64(i)) / 1e6, To: lo * math.Pow(ratio, float64(i+1)) / 1e6}
	}
	for _, bar := range h.Distribution() {
		if bar.Count == 0 {
			continue
		}
		mid := float64(bar.From+bar.To) / 2
		i := int(math.Floor(math.Log(math.Max(mid, lo)/lo) / math.Log(ratio)))
		i = max(0, min(n-1, i))
		bins[i].Count += bar.Count
	}
	return bins
}
