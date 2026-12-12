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
	// spare holds interval histograms that a snapshot has encoded and
	// reset, ready for the next interval. A fresh one is a ~200 KB
	// allocation per series per interval, made under the lock.
	spare []*hdr.Histogram

	cpuNanos uint64

	// lanes are child recorders with locks of their own (see Lane). The
	// read methods fold them in. Set before recording starts.
	lanes []*Recorder
}

// Lane returns a child recorder with its own lock whose counts and
// samples this recorder's reads (Counters, Histograms, Quantiles,
// Percentile, snapshots, Merge) include. A goroutine that must not wait
// behind the hot path, such as the scheduler's timing thread, records into
// its own lane. Call it before recording starts.
func (r *Recorder) Lane() *Recorder {
	l := New()
	r.mu.Lock()
	r.lanes = append(r.lanes, l)
	r.mu.Unlock()
	return l
}

// Lanes returns n new lanes (at least one), for goroutines to share by
// index: a recorder that every executor updates puts them all in a queue
// for one lock, while n lanes split that queue n ways. Each lane keeps its
// own histograms (about 200 KB per series each), so n trades memory for
// contention and should stay near the number of CPUs, not the number of
// goroutines. Call it before recording starts.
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
	recordHist(r.histograms, series, nanos, nil)
	recordHist(r.intervalHistograms, series, nanos, &r.spare)
}

func recordHist(m map[string]*hdr.Histogram, series string, nanos int64, spare *[]*hdr.Histogram) {
	h := m[series]
	if h == nil {
		if spare != nil && len(*spare) > 0 {
			n := len(*spare) - 1
			h = (*spare)[n]
			(*spare)[n] = nil
			*spare = (*spare)[:n]
		} else {
			h = iev.NewLatencyHistogram()
		}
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
	// Only the swap happens under the lock. Encoding a histogram costs
	// ~0.3 ms, so encoding a plan's few hundred series while holding the
	// lock stalled every executor and the timing thread once an interval:
	// a scheduler-lag spike and late requests on every snapshot.
	r.mu.Lock()
	values := r.intervalCounters
	hs := r.intervalHistograms
	r.intervalCounters = map[string]uint64{}
	r.intervalHistograms = make(map[string]*hdr.Histogram, len(hs))
	lanes := r.lanes
	// The spares go with the swap: a lane's series this recorder did not
	// record itself this interval is merged into one of them.
	spares := r.spare
	r.spare = nil
	r.mu.Unlock()

	// A lane's interval is cut at the same moment and folded in. Its
	// histograms are merged into this recorder's (which are reset after
	// encoding), then reset and returned to the lane as spares. They are
	// never adopted: when the executors record only into lanes, adopting
	// left the first lane to allocate a fresh ~200 KB histogram for every
	// series every interval.
	type laneSpare struct {
		lane *Recorder
		h    *hdr.Histogram
	}
	var back []laneSpare
	for _, l := range lanes {
		l.mu.Lock()
		lc, lh := l.intervalCounters, l.intervalHistograms
		l.intervalCounters = map[string]uint64{}
		l.intervalHistograms = make(map[string]*hdr.Histogram, len(lh))
		l.mu.Unlock()
		for k, v := range lc {
			values[k] += v
		}
		for k, h := range lh {
			dst, ok := hs[k]
			if !ok {
				if n := len(spares); n > 0 {
					dst = spares[n-1]
					spares[n-1] = nil
					spares = spares[:n-1]
				} else {
					dst = iev.NewLatencyHistogram()
				}
				hs[k] = dst
			}
			dst.Merge(h)
			h.Reset()
			back = append(back, laneSpare{l, h})
		}
	}
	for _, b := range back {
		b.lane.mu.Lock()
		b.lane.spare = append(b.lane.spare, b.h)
		b.lane.mu.Unlock()
	}

	maps.Copy(values, gauges)
	keys := make([]string, 0, len(hs))
	for k := range hs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var hists []*evidencev0.Histogram
	done := make([]*hdr.Histogram, 0, len(hs))
	for _, k := range keys {
		h := hs[k]
		if h == nil {
			continue
		}
		if msg, err := iev.ToProto(k, h); err == nil {
			hists = append(hists, msg)
		}
		h.Reset()
		done = append(done, h)
	}
	r.mu.Lock()
	// Keep at most one interval's worth of spares: a series that stops
	// reporting does not pin its histogram for the rest of the run.
	for _, pool := range [][]*hdr.Histogram{spares, done} {
		if room := len(hs) - len(r.spare); room > 0 {
			r.spare = append(r.spare, pool[:min(room, len(pool))]...)
		}
	}
	r.mu.Unlock()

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
	for k, v := range r.counters {
		out[k] = v
	}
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
	for k, v := range r.gauges {
		out[k] = v
	}
	return out
}

// Histograms returns the run-total HDR histograms. The map is a copy; the
// histogram values may be the recorder's own and must not be mutated. A
// series that a lane also recorded is a merged copy.
func (r *Recorder) Histograms() map[string]*hdr.Histogram {
	var laneHists []map[string]*hdr.Histogram
	for _, l := range r.laneList() {
		laneHists = append(laneHists, l.Histograms())
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]*hdr.Histogram, len(r.histograms))
	for k, h := range r.histograms {
		out[k] = h
	}
	// Only a series both sides recorded is copied, under the lock so the
	// copy does not race the hot path.
	cloned := map[string]bool{}
	for _, lh := range laneHists {
		for k, h := range lh {
			dst, ok := out[k]
			switch {
			case !ok:
				out[k] = h
			case cloned[k]:
				dst.Merge(h)
			default:
				c := dst.Clone()
				c.Merge(h)
				out[k] = c
				cloned[k] = true
			}
		}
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
	// Read under the locks: a lane's series is merged into a copy taken
	// under both, so nothing here races the hot path.
	r.mu.Lock()
	hists := make(map[string]*hdr.Histogram, len(r.histograms))
	for k, h := range r.histograms {
		hists[k] = h
	}
	lanes := r.lanes
	if len(lanes) > 0 {
		for k, h := range hists {
			hists[k] = h.Clone()
		}
	}
	r.mu.Unlock()
	if len(lanes) == 0 {
		r.mu.Lock()
		defer r.mu.Unlock()
	}
	for _, l := range lanes {
		l.mu.Lock()
		for k, h := range l.histograms {
			if dst, ok := hists[k]; ok {
				dst.Merge(h)
			} else {
				hists[k] = h.Clone()
			}
		}
		l.mu.Unlock()
	}
	out := make(map[string]SeriesQuantiles, len(hists))
	for k, h := range hists {
		q := SeriesQuantiles{Count: h.TotalCount(), Values: make([]int64, len(percentiles))}
		for i, p := range percentiles {
			q.Values[i] = h.ValueAtPercentile(p)
		}
		out[k] = q
	}
	return out
}
