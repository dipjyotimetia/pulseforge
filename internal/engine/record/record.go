// Package record collects per-executor counters, gauges, and latency histograms.
// Interval buffers swap out on Snapshot; run totals stay for the life of the recorder.
package record

import (
	"maps"
	"slices"
	"sync"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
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
//
// Histograms are sparse (evidence.NewPackedHistogram): a series costs the
// buckets it fills, a few kilobytes, not the ~196 KB of a dense HDR
// histogram, and encodes to the same bytes. A recorder with lanes keeps the
// run-total histograms; a lane keeps only the current interval's, which the
// recorder folds into its run totals at each snapshot, so the run totals
// exist once however many lanes record.
type Recorder struct {
	mu sync.Mutex

	counters   map[string]uint64
	gauges     map[string]float64
	histograms map[string]*hdr.PackedHistogram

	intervalCounters   map[string]uint64
	intervalHistograms map[string]*hdr.PackedHistogram
	// spare holds interval histograms a snapshot has encoded and reset,
	// by series, ready for the next interval: a reset histogram keeps the
	// storage its buckets grew.
	spare map[string]*hdr.PackedHistogram

	cpuNanos uint64

	// lanes are child recorders with locks of their own (see Lane). The
	// read methods fold them in. Set before recording starts.
	lanes []*Recorder
	// lane marks a child recorder: it records interval histograms only,
	// and its parent folds them into the run totals at each snapshot.
	lane bool
}

// Lane returns a child recorder with its own lock whose counts and
// samples this recorder's reads (Counters, Histograms, Quantiles,
// Percentile, snapshots, Merge) include. A goroutine that must not wait
// behind the hot path, such as the scheduler's timing thread, records into
// its own lane. Call it before recording starts. Read a lane only through
// its recorder: its histograms hold the current interval only.
func (r *Recorder) Lane() *Recorder {
	l := New()
	l.lane = true
	r.mu.Lock()
	r.lanes = append(r.lanes, l)
	r.mu.Unlock()
	return l
}

// Lanes returns n new lanes (at least one), for goroutines to share by
// index: a recorder that every executor updates puts them all in a queue
// for one lock, while n lanes split that queue n ways. A lane keeps only
// its current interval's histograms, so lanes cost little memory; n
// should still stay near the number of CPUs. Call it before recording
// starts.
func (r *Recorder) Lanes(n int) []*Recorder {
	out := make([]*Recorder, max(n, 1))
	for i := range out {
		out[i] = r.Lane()
	}
	return out
}

// laneList is the lanes, read under the lock.
func (r *Recorder) laneList() []*Recorder {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lanes
}

// New returns an empty recorder.
func New() *Recorder {
	return &Recorder{
		counters:           map[string]uint64{},
		gauges:             map[string]float64{},
		histograms:         map[string]*hdr.PackedHistogram{},
		intervalCounters:   map[string]uint64{},
		intervalHistograms: map[string]*hdr.PackedHistogram{},
		spare:              map[string]*hdr.PackedHistogram{},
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
	if !r.lane {
		h := r.histograms[series]
		if h == nil {
			h = iev.NewPackedHistogram()
			r.histograms[series] = h
		}
		iev.RecordClamped(h, nanos)
	}
	h := r.intervalHistograms[series]
	if h == nil {
		if h = r.spare[series]; h != nil {
			delete(r.spare, series)
		} else {
			h = iev.NewPackedHistogram()
		}
		r.intervalHistograms[series] = h
	}
	iev.RecordClamped(h, nanos)
}

// Snapshot moves interval counters and interval histograms into an IntervalSnapshot
// and resets only those interval buffers. Run totals are unchanged.
// startUnix and endUnix are unix timestamps in nanoseconds.
func (r *Recorder) Snapshot(startUnix, endUnix int64) *evidencev0.IntervalSnapshot {
	return r.SnapshotWith(startUnix, endUnix, nil)
}

// laneCut is one lane's interval, cut at a snapshot.
type laneCut struct {
	lane *Recorder
	hs   map[string]*hdr.PackedHistogram
}

// SnapshotWith is Snapshot plus sampled gauges: values read at the end of
// the interval (active journeys, users) that are stored in the interval's
// counters only, never in the run totals. A gauge replaces any interval
// counter of the same name.
func (r *Recorder) SnapshotWith(startUnix, endUnix int64, gauges map[string]uint64) *evidencev0.IntervalSnapshot {
	// Only the swaps and the fold of the lanes into the run totals
	// happen under the lock. Encoding a histogram costs ~0.3 ms, so
	// encoding a plan's few hundred series while holding the lock stalled
	// every executor and the timing thread once an interval.
	r.mu.Lock()
	values := r.intervalCounters
	hs := r.intervalHistograms
	r.intervalCounters = map[string]uint64{}
	r.intervalHistograms = make(map[string]*hdr.PackedHistogram, len(hs))
	// Each lane's interval is cut at the same moment and folded into the
	// run totals while the recorder's lock is held, so a reader (which
	// takes this lock first) sees every sample exactly once.
	var cuts []laneCut
	for _, l := range r.lanes {
		l.mu.Lock()
		lc, lh := l.intervalCounters, l.intervalHistograms
		l.intervalCounters = map[string]uint64{}
		l.intervalHistograms = make(map[string]*hdr.PackedHistogram, len(lh))
		l.mu.Unlock()
		for k, v := range lc {
			values[k] += v
		}
		for k, h := range lh {
			tot := r.histograms[k]
			if tot == nil {
				tot = iev.NewPackedHistogram()
				r.histograms[k] = tot
			}
			tot.Merge(h)
		}
		if len(lh) > 0 {
			cuts = append(cuts, laneCut{l, lh})
		}
	}
	r.mu.Unlock()

	// The interval's histogram of a series is the recorder's own, with
	// every lane's merged in. A lane's histograms go back to it, reset,
	// to reuse.
	for _, c := range cuts {
		for k, h := range c.hs {
			dst := hs[k]
			if dst == nil {
				dst = r.takeSpare(k)
				hs[k] = dst
			}
			dst.Merge(h)
			h.Reset()
		}
		c.lane.mu.Lock()
		maps.Copy(c.lane.spare, c.hs)
		c.lane.mu.Unlock()
	}

	maps.Copy(values, gauges)
	keys := make([]string, 0, len(hs))
	for k := range hs {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	hists := make([]*evidencev0.Histogram, 0, len(keys))
	for _, k := range keys {
		h := hs[k]
		if h == nil {
			continue
		}
		if msg, err := iev.PackedToProto(k, h); err == nil {
			hists = append(hists, msg)
		}
		h.Reset()
	}
	r.mu.Lock()
	maps.Copy(r.spare, hs)
	r.mu.Unlock()

	return &evidencev0.IntervalSnapshot{
		StartUnixNano: startUnix,
		EndUnixNano:   endUnix,
		Counters:      &evidencev0.Counters{Values: values},
		Histograms:    hists,
	}
}

// takeSpare is a reset interval histogram for series, or a new one.
func (r *Recorder) takeSpare(series string) *hdr.PackedHistogram {
	r.mu.Lock()
	defer r.mu.Unlock()
	if h := r.spare[series]; h != nil {
		delete(r.spare, series)
		return h
	}
	return iev.NewPackedHistogram()
}

// Percentile returns the value at percentile p (0-100) of a run-total
// series, or 0 when the series is empty. It does not copy the histogram.
func (r *Recorder) Percentile(series string, p float64) int64 {
	q := r.Quantiles(p)[series]
	if q.Count == 0 {
		return 0
	}
	return q.Values[0]
}

// Counters returns a copy of the run-total counters.
func (r *Recorder) Counters() map[string]uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]uint64, len(r.counters))
	maps.Copy(out, r.counters)
	for _, l := range r.lanes {
		for k, v := range l.Counters() {
			out[k] += v
		}
	}
	return out
}

// Gauges returns a copy of the gauges.
func (r *Recorder) Gauges() map[string]float64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]float64, len(r.gauges))
	maps.Copy(out, r.gauges)
	return out
}

// Histograms returns the run-total histograms, as dense copies the caller
// owns (a lane's current interval included). A dense histogram costs
// ~196 KB a series: prefer HistogramsOf for the series you need.
func (r *Recorder) Histograms() map[string]*hdr.Histogram {
	return r.HistogramsOf(nil)
}

// HistogramsOf is Histograms restricted to the series keep accepts (all of
// them when keep is nil).
func (r *Recorder) HistogramsOf(keep func(string) bool) map[string]*hdr.Histogram {
	out := map[string]*hdr.Histogram{}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.runTotalsLocked(keep, func(k string, parts []*hdr.PackedHistogram) {
		d := iev.NewLatencyHistogram()
		for _, p := range parts {
			p.MergeInto(d)
		}
		out[k] = d
	})
	return out
}

// runTotalsLocked calls fn with each run-total series (those keep
// accepts, or all when keep is nil) and its parts: the recorder's own
// run-total histogram and a copy of every lane's current interval of it,
// copied under that lane's lock. The caller holds r.mu, which a snapshot
// also holds while it folds the lanes into the run totals, so every
// sample is in exactly one part.
func (r *Recorder) runTotalsLocked(keep func(string) bool, fn func(series string, parts []*hdr.PackedHistogram)) {
	parts := map[string][]*hdr.PackedHistogram{}
	for k, h := range r.histograms {
		if keep == nil || keep(k) {
			parts[k] = append(parts[k], h)
		}
	}
	for _, l := range r.lanes {
		l.mu.Lock()
		for k, h := range l.intervalHistograms {
			if keep == nil || keep(k) {
				parts[k] = append(parts[k], h.Clone())
			}
		}
		l.mu.Unlock()
	}
	for k, ps := range parts {
		fn(k, ps)
	}
}

// Series lists the run's histogram series, sorted.
func (r *Recorder) Series() []string {
	seen := map[string]bool{}
	r.mu.Lock()
	for k := range r.histograms {
		seen[k] = true
	}
	for _, l := range r.lanes {
		l.mu.Lock()
		for k := range l.intervalHistograms {
			seen[k] = true
		}
		l.mu.Unlock()
	}
	r.mu.Unlock()
	return slices.Sorted(maps.Keys(seen))
}

// EncodedHistograms encodes every run-total series (lanes' current
// intervals included) for the evidence bundle, from the sparse histograms:
// no dense copy is made.
func (r *Recorder) EncodedHistograms() (map[string]*evidencev0.Histogram, error) {
	out := map[string]*evidencev0.Histogram{}
	var err error
	r.mu.Lock()
	defer r.mu.Unlock()
	r.runTotalsLocked(nil, func(k string, parts []*hdr.PackedHistogram) {
		if err != nil {
			return
		}
		p := parts[0]
		if len(parts) > 1 {
			p = p.Clone()
			for _, q := range parts[1:] {
				p.Merge(q)
			}
		}
		out[k], err = iev.PackedToProto(k, p)
	})
	return out, err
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
	for _, l := range src.laneList() {
		absorb(dst, l)
	}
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
		dst.histograms[k] = mergePacked(dst.histograms[k], h)
	}
	for k, h := range src.intervalHistograms {
		if src.lane {
			// A lane's interval is part of the run total too.
			dst.histograms[k] = mergePacked(dst.histograms[k], h)
		}
		dst.intervalHistograms[k] = mergePacked(dst.intervalHistograms[k], h)
	}
}

func mergePacked(dst, src *hdr.PackedHistogram) *hdr.PackedHistogram {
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
	out := map[string]SeriesQuantiles{}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.runTotalsLocked(nil, func(k string, parts []*hdr.PackedHistogram) {
		h := parts[0]
		if len(parts) > 1 {
			h = h.Clone()
			for _, p := range parts[1:] {
				h.Merge(p)
			}
		}
		q := SeriesQuantiles{Count: h.TotalCount(), Values: make([]int64, len(percentiles))}
		for i, p := range percentiles {
			q.Values[i] = h.ValueAtPercentile(p)
		}
		out[k] = q
	})
	return out
}
