package report

import (
	"cmp"
	"math"
	"slices"
	"strings"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
)

// MaxPoints caps the samples per time series, so a long run's report stays
// small: adjacent intervals are merged (counters summed, histograms merged,
// gauges take the last value) until at most this many remain.
const MaxPoints = 300

// bucket is one point of the timeline: one or more merged intervals.
type bucket struct {
	start, end time.Time
	counters   map[string]uint64
	// hists are sparse: a bucket holds every drawn series of the run, and
	// a long run of many steps has hundreds of buckets.
	hists map[string]*hdr.PackedHistogram
	// gauges hold the last interval's value of each sampled gauge.
	gauges map[string]uint64
}

// timeline is the run's interval series on one shared x axis, in seconds
// from the run start.
type timeline struct {
	buckets []bucket
	xs      []float64 // bucket mid-points
	secs    []float64 // bucket widths
	span    float64   // x axis length
	step    time.Duration
	// merged caches mergedSteps per step set: each chart and KPI that
	// draws "all requests" reads the same per-bucket merge.
	merged map[string][]*hdr.PackedHistogram
}

// isGauge reports whether an interval key is a sampled gauge (value at the
// end of the interval) rather than a counter.
func isGauge(key string) bool {
	return key == "vus" || key == "in_flight" || iev.IsPeakGauge(key) || strings.HasPrefix(key, "active.")
}

// combineGauge folds one interval's gauge value into a bucket's: a
// high-water mark keeps the largest, a sampled gauge the latest.
func combineGauge(m map[string]uint64, key string, v uint64) {
	if iev.IsPeakGauge(key) {
		m[key] = max(m[key], v)
		return
	}
	m[key] = v
}

// newTimeline groups intervals into at most maxPoints buckets.
func newTimeline(ev *Evidence, maxPoints int) *timeline {
	ivs := ev.Intervals
	tl := &timeline{}
	if len(ivs) == 0 {
		return tl
	}
	origin := ev.Start
	if origin.IsZero() || ivs[0].Start.Before(origin) {
		origin = ivs[0].Start
	}
	// A short trailing interval (the run's last partial second) makes a
	// noisy rate; fold it into the one before.
	if n := len(ivs); n >= 3 {
		last, prev := ivs[n-1].End.Sub(ivs[n-1].Start), ivs[n-2].End.Sub(ivs[n-2].Start)
		if last < prev/2 {
			merged := Interval{Start: ivs[n-2].Start, End: ivs[n-1].End, Counters: map[string]uint64{}, Histograms: map[string]*hdr.PackedHistogram{}}
			for _, iv := range ivs[n-2:] {
				for k, v := range iv.Counters {
					if isGauge(k) {
						combineGauge(merged.Counters, k, v)
					} else {
						merged.Counters[k] += v
					}
				}
				for k, h := range iv.Histograms {
					if h == nil {
						continue
					}
					if merged.Histograms[k] == nil {
						merged.Histograms[k] = iev.NewPackedHistogram()
					}
					merged.Histograms[k].Merge(h)
				}
			}
			ivs = append(append([]Interval(nil), ivs[:n-2]...), merged)
		}
	}
	per := 1
	if maxPoints > 0 && len(ivs) > maxPoints {
		per = (len(ivs) + maxPoints - 1) / maxPoints
	}
	for i := 0; i < len(ivs); i += per {
		grp := ivs[i:min(i+per, len(ivs))]
		b := bucket{start: grp[0].Start, end: grp[len(grp)-1].End, counters: map[string]uint64{}, hists: map[string]*hdr.PackedHistogram{}, gauges: map[string]uint64{}}
		for _, iv := range grp {
			for k, v := range iv.Counters {
				if isGauge(k) {
					combineGauge(b.gauges, k, v)
				} else {
					b.counters[k] += v
				}
			}
			for k, h := range iv.Histograms {
				if h == nil {
					continue
				}
				if len(grp) == 1 {
					b.hists[k] = h
					continue
				}
				if b.hists[k] == nil {
					b.hists[k] = iev.NewPackedHistogram()
				}
				b.hists[k].Merge(h)
			}
		}
		d := b.end.Sub(b.start).Seconds()
		tl.buckets = append(tl.buckets, b)
		tl.secs = append(tl.secs, d)
		tl.xs = append(tl.xs, b.end.Sub(origin).Seconds()-d/2)
	}
	tl.span = tl.buckets[len(tl.buckets)-1].end.Sub(origin).Seconds()
	w := tl.secs[len(tl.secs)/2]
	tl.step = time.Duration(w * float64(time.Second))
	return tl
}

func (tl *timeline) len() int { return len(tl.buckets) }

// rate is a counter per second in each bucket.
func (tl *timeline) rate(key string) []float64 {
	return tl.rateOf(func(b bucket) uint64 { return b.counters[key] })
}

func (tl *timeline) rateOf(f func(bucket) uint64) []float64 {
	out := make([]float64, len(tl.buckets))
	for i, b := range tl.buckets {
		out[i] = math.NaN()
		if tl.secs[i] > 0 {
			out[i] = float64(f(b)) / tl.secs[i]
		}
	}
	return out
}

// sumRate is the per-second sum of every counter matching keep.
func (tl *timeline) sumRate(keep func(string) bool) []float64 {
	return tl.rateOf(func(b bucket) uint64 {
		var n uint64
		for k, v := range b.counters {
			if keep(k) {
				n += v
			}
		}
		return n
	})
}

// gauge is a sampled gauge's value per bucket; NaN where absent.
func (tl *timeline) gauge(key string) []float64 {
	out := make([]float64, len(tl.buckets))
	for i, b := range tl.buckets {
		out[i] = math.NaN()
		if v, ok := b.gauges[key]; ok {
			out[i] = float64(v)
		}
	}
	return out
}

// peakGauge is a gauge's high-water mark per bucket (key_peak) when the
// evidence records one, else the gauge's end-of-interval samples, which
// can miss a burst between two readings.
func (tl *timeline) peakGauge(key string) []float64 {
	if pk := key + "_peak"; tl.hasGauge(pk) {
		return tl.gauge(pk)
	}
	return tl.gauge(key)
}

func (tl *timeline) hasGauge(key string) bool {
	for _, b := range tl.buckets {
		if _, ok := b.gauges[key]; ok {
			return true
		}
	}
	return false
}

// pct is a percentile in milliseconds of the histogram hist picks from
// each bucket; NaN where empty.
func (tl *timeline) pct(hist func(bucket) *hdr.PackedHistogram, p float64) []float64 {
	out := make([]float64, len(tl.buckets))
	for i, b := range tl.buckets {
		out[i] = math.NaN()
		if h := hist(b); h != nil && h.TotalCount() > 0 {
			if p >= 100 {
				out[i] = float64(h.Max()) / 1e6
			} else {
				out[i] = float64(h.ValueAtPercentile(p)) / 1e6
			}
		}
	}
	return out
}

func (tl *timeline) histKey(key string) func(bucket) *hdr.PackedHistogram {
	return func(b bucket) *hdr.PackedHistogram { return b.hists[key] }
}

// overall is each bucket's latency over every step in steps: the
// "all requests" series. It is merged once per step set.
func (tl *timeline) overall(steps []stepSeries) func(bucket) *hdr.PackedHistogram {
	keys := make([]string, len(steps))
	for i, s := range steps {
		keys[i] = s.key
	}
	id := strings.Join(keys, "\x00")
	per, ok := tl.merged[id]
	if !ok {
		per = make([]*hdr.PackedHistogram, len(tl.buckets))
		for i, b := range tl.buckets {
			per[i] = mergeBucketSteps(b.hists, steps)
		}
		if tl.merged == nil {
			tl.merged = map[string][]*hdr.PackedHistogram{}
		}
		tl.merged[id] = per
	}
	at := make(map[time.Time]*hdr.PackedHistogram, len(tl.buckets))
	for i, b := range tl.buckets {
		at[b.start] = per[i]
	}
	return func(b bucket) *hdr.PackedHistogram { return at[b.start] }
}

// mergeBucketSteps merges a bucket's latency_nano step histograms; nil when
// none has samples.
func mergeBucketSteps(hists map[string]*hdr.PackedHistogram, steps []stepSeries) *hdr.PackedHistogram {
	var out *hdr.PackedHistogram
	for _, s := range steps {
		h := hists[s.key]
		if s.measure != "latency_nano" || h == nil || h.TotalCount() == 0 {
			continue
		}
		if out == nil {
			out = iev.NewPackedHistogram()
		}
		out.Merge(h)
	}
	return out
}

// keys lists the interval counter suffixes under prefix, most total first.
func (tl *timeline) keys(prefix string) []string {
	tot := map[string]uint64{}
	for _, b := range tl.buckets {
		for k, v := range b.counters {
			if rest, ok := strings.CutPrefix(k, prefix); ok && rest != "" {
				tot[rest] += v
			}
		}
	}
	return sortedByCount(tot)
}

// sortedByCount lists map keys by descending value, then name.
func sortedByCount(m map[string]uint64) []string {
	out := make([]string, 0, len(m))
	for k, v := range m {
		if v > 0 {
			out = append(out, k)
		}
	}
	slices.SortFunc(out, func(a, b string) int {
		return cmp.Or(cmp.Compare(m[b], m[a]), strings.Compare(a, b))
	})
	return out
}

// peak is the largest non-NaN value, or NaN.
func peak(vs []float64) float64 {
	p := math.NaN()
	for _, v := range vs {
		if !math.IsNaN(v) && (math.IsNaN(p) || v > p) {
			p = v
		}
	}
	return p
}
