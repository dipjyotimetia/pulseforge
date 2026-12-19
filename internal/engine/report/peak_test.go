package report

import (
	"math"
	"testing"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
)

// Downsampling keeps the largest high-water mark of the intervals it
// merges, and the peak figures read it rather than the end-of-interval
// samples.
func TestPeakGaugeTakesMaxWhenMerging(t *testing.T) {
	start := time.Unix(1000, 0)
	var ivs []Interval
	for i := range 6 {
		ivs = append(ivs, Interval{
			Start: start.Add(time.Duration(i) * time.Second), End: start.Add(time.Duration(i+1) * time.Second),
			Counters:   map[string]uint64{"in_flight": 2, iev.InFlightPeak: uint64(10 * (i%3 + 1)), "ops.total": 1},
			Histograms: map[string]*hdr.Histogram{},
		})
	}
	ivs[1].Counters[iev.InFlightPeak] = 90
	tl := newTimeline(&Evidence{Start: start, Intervals: ivs}, 2)
	if got := peak(tl.peakGauge("in_flight")); got != 90 {
		t.Fatalf("peak in flight %v, want 90 (the burst in interval 2)", got)
	}
	// Without the high-water mark the samples are used.
	for i := range ivs {
		delete(ivs[i].Counters, iev.InFlightPeak)
	}
	tl = newTimeline(&Evidence{Start: start, Intervals: ivs}, 2)
	if got := peak(tl.peakGauge("in_flight")); got != 2 || math.IsNaN(got) {
		t.Fatalf("peak from samples %v, want 2", got)
	}
}
