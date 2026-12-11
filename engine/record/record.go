// Package record collects per-executor counters, gauges, and latency histograms.
// Interval buffers swap out on Snapshot; run totals stay for the life of the recorder.
package record

import (
	"maps"
	"sort"
	"sync"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
)

const (
	counterMissedArrival = "missed_arrival"
	counterLagSamples    = "scheduler_lag_samples"
	seriesSchedulerLag   = "scheduler_lag_nano"
	counterCreditStarve  = "credit_starvation"
	counterSocketErrors  = "socket_errors"
	gaugeFDPressure      = "fd_pressure"
	gaugePortPressure    = "port_pressure"
	counterCPUNanos      = "cpu_nanos"
)

// Recorder is one executor's metric state. Methods are safe for concurrent use.
// The hot path takes a short mutex: counter maps are not atomically updatable.
type Recorder struct {
	mu sync.Mutex

	counters   map[string]uint64
	gauges     map[string]float64
	histograms map[string]*hdr.Histogram

	intervalCounters   map[string]uint64
	intervalHistograms map[string]*hdr.Histogram

	cpuNanos uint64
}

// New returns an empty recorder.
func New() *Recorder {
	return &Recorder{
		counters:           map[string]uint64{},
		gauges:             map[string]float64{},
		histograms:         map[string]*hdr.Histogram{},
		intervalCounters:   map[string]uint64{},
		intervalHistograms: map[string]*hdr.Histogram{},
	}
}

// Add increments a run-total counter and the current interval counter.
func (r *Recorder) Add(name string, n uint64) {
	r.mu.Lock()
	r.addLocked(name, n)
	r.mu.Unlock()
}

func (r *Recorder) addLocked(name string, n uint64) {
	r.counters[name] += n
	r.intervalCounters[name] += n
}

// SetGauge sets a run-level gauge. Gauges are not part of interval snapshots.
func (r *Recorder) SetGauge(name string, v float64) {
	r.mu.Lock()
	r.gauges[name] = v
	r.mu.Unlock()
}

// Observe records a latency sample on the run histogram and the interval histogram.
// Values outside the evidence HDR range are clamped so the sample is kept.
func (r *Recorder) Observe(series string, nanos int64) {
	r.mu.Lock()
	r.observeLocked(series, nanos)
	r.mu.Unlock()
}

func (r *Recorder) observeLocked(series string, nanos int64) {
	recordHist(r.histograms, series, nanos)
	recordHist(r.intervalHistograms, series, nanos)
}

func recordHist(m map[string]*hdr.Histogram, series string, nanos int64) {
	h := m[series]
	if h == nil {
		h = iev.NewLatencyHistogram()
		m[series] = h
	}
	if nanos < iev.LowestTrackableNano {
		nanos = iev.LowestTrackableNano
	} else if nanos > iev.HighestTrackableNano {
		nanos = iev.HighestTrackableNano
	}
	_ = h.RecordValue(nanos)
}

// Snapshot moves interval counters and interval histograms into an IntervalSnapshot
// and resets only those interval buffers. Run totals are unchanged.
// startUnix and endUnix are unix timestamps in nanoseconds.
func (r *Recorder) Snapshot(startUnix, endUnix int64) *evidencev0.IntervalSnapshot {
	return r.SnapshotWith(startUnix, endUnix, nil)
}

// SnapshotWith is Snapshot plus sampled gauges: values read at the end of
// the interval (active journeys, users) that are stored in the interval's
// counters only, never in the run totals. A gauge replaces any interval
// counter of the same name.
func (r *Recorder) SnapshotWith(startUnix, endUnix int64, gauges map[string]uint64) *evidencev0.IntervalSnapshot {
	r.mu.Lock()
	defer r.mu.Unlock()

	values := r.intervalCounters
	r.intervalCounters = map[string]uint64{}
	maps.Copy(values, gauges)

	keys := make([]string, 0, len(r.intervalHistograms))
	for k := range r.intervalHistograms {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var hists []*evidencev0.Histogram
	for _, k := range keys {
		h := r.intervalHistograms[k]
		if h == nil {
			continue
		}
		msg, err := iev.ToProto(k, h)
		if err != nil {
			continue
		}
		hists = append(hists, msg)
	}
	r.intervalHistograms = map[string]*hdr.Histogram{}

	return &evidencev0.IntervalSnapshot{
		StartUnixNano: startUnix,
		EndUnixNano:   endUnix,
		Counters:      &evidencev0.Counters{Values: values},
		Histograms:    hists,
	}
}

// Percentile returns the value at percentile p (0-100) of a run-total
// series, or 0 when the series is empty. It does not copy the histogram.
func (r *Recorder) Percentile(series string, p float64) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	h := r.histograms[series]
	if h == nil || h.TotalCount() == 0 {
		return 0
	}
	return h.ValueAtPercentile(p)
}

// Counters returns a copy of the run-total counters.
func (r *Recorder) Counters() map[string]uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]uint64, len(r.counters))
	for k, v := range r.counters {
		out[k] = v
	}
	return out
}

// Gauges returns a copy of the gauges.
func (r *Recorder) Gauges() map[string]float64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]float64, len(r.gauges))
	for k, v := range r.gauges {
		out[k] = v
	}
	return out
}

// Histograms returns the run-total HDR histograms. The map is a copy; the
// histogram values are the recorder's own and must not be mutated.
func (r *Recorder) Histograms() map[string]*hdr.Histogram {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]*hdr.Histogram, len(r.histograms))
	for k, h := range r.histograms {
		out[k] = h
	}
	return out
}

// Merge sums counters, merges HDR histograms, and takes the max of each gauge.
// Nil parts are skipped. Interval buffers are merged the same way.
func Merge(parts ...*Recorder) *Recorder {
	out := New()
	for _, p := range parts {
		if p == nil {
			continue
		}
		absorb(out, p)
	}
	return out
}

func absorb(dst, src *Recorder) {
	src.mu.Lock()
	defer src.mu.Unlock()
	for k, v := range src.counters {
		dst.counters[k] += v
	}
	for k, v := range src.intervalCounters {
		dst.intervalCounters[k] += v
	}
	for k, v := range src.gauges {
		if cur, ok := dst.gauges[k]; !ok || v > cur {
			dst.gauges[k] = v
		}
	}
	for k, h := range src.histograms {
		dst.histograms[k] = mergeHist(dst.histograms[k], h)
	}
	for k, h := range src.intervalHistograms {
		dst.intervalHistograms[k] = mergeHist(dst.intervalHistograms[k], h)
	}
}

func mergeHist(dst, src *hdr.Histogram) *hdr.Histogram {
	if src == nil {
		return dst
	}
	if dst == nil {
		return src.Clone()
	}
	dst.Merge(src)
	return dst
}

// NoteMiss counts a missed arrival and a per-cause counter missed_arrival.<cause>.
func (r *Recorder) NoteMiss(cause string) {
	r.mu.Lock()
	r.addLocked(counterMissedArrival, 1)
	if cause != "" {
		r.addLocked(counterMissedArrival+"."+cause, 1)
	}
	r.mu.Unlock()
}

// NoteLag records scheduler lag in scheduler_lag_nano and counts scheduler_lag_samples.
func (r *Recorder) NoteLag(nanos int64) {
	r.mu.Lock()
	r.observeLocked(seriesSchedulerLag, nanos)
	r.addLocked(counterLagSamples, 1)
	r.mu.Unlock()
}

// NoteCreditStarvation counts an adapter credit-window stall.
func (r *Recorder) NoteCreditStarvation() {
	r.Add(counterCreditStarve, 1)
}

// NoteSocketError counts a sidecar or HTTP socket error.
func (r *Recorder) NoteSocketError() {
	r.Add(counterSocketErrors, 1)
}

// NoteFDPressure records the process file-descriptor count.
func (r *Recorder) NoteFDPressure(fds int) {
	r.SetGauge(gaugeFDPressure, float64(fds))
}

// NotePortPressure records the ephemeral port count in use.
func (r *Recorder) NotePortPressure(ephemeral int) {
	r.SetGauge(gaugePortPressure, float64(ephemeral))
}

// SampleCPU adds cpu_nanos from the process CPU time (/proc/self/stat or getrusage).
// Each call adds the increase since the previous sample.
func (r *Recorder) SampleCPU() {
	n := processCPUNanos()
	r.mu.Lock()
	defer r.mu.Unlock()
	var delta uint64
	if n > r.cpuNanos {
		delta = n - r.cpuNanos
	}
	r.cpuNanos = n
	if delta > 0 {
		r.addLocked(counterCPUNanos, delta)
	}
}

// SeriesQuantiles is one histogram's count and values at requested
// percentiles, in nanoseconds.
type SeriesQuantiles struct {
	Count  int64
	Values []int64
}

// Quantiles reads every histogram under the lock, so it is safe while the
// run is still observing.
func (r *Recorder) Quantiles(percentiles ...float64) map[string]SeriesQuantiles {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]SeriesQuantiles, len(r.histograms))
	for k, h := range r.histograms {
		q := SeriesQuantiles{Count: h.TotalCount(), Values: make([]int64, len(percentiles))}
		for i, p := range percentiles {
			q.Values[i] = h.ValueAtPercentile(p)
		}
		out[k] = q
	}
	return out
}
