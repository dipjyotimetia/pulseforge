package evidence

import hdr "github.com/HdrHistogram/hdrhistogram-go"

// Percentile returns the recorded value at a percentile (0-100).
func Percentile(h *hdr.Histogram, percentile float64) int64 {
	if h == nil || h.TotalCount() == 0 {
		return 0
	}
	return h.ValueAtPercentile(percentile)
}
