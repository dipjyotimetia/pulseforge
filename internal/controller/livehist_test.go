package controller

import (
	"math"
	"testing"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
	"google.golang.org/protobuf/proto"
)

func TestLiveBucketBounds(t *testing.T) {
	for _, v := range []int64{0, 1, 63, 64, 65, 127, 128, 1000, 999_999, 1 << 40, math.MaxInt64} {
		i := liveBucket(v)
		lo, w := liveBucketBounds(i)
		if v < lo || v-lo >= w || i >= liveBuckets {
			t.Fatalf("v=%d bucket %d [%d,+%d)", v, i, lo, w)
		}
		if v >= 64 && float64(w)/float64(lo) > 1.0/32+1e-12 {
			t.Fatalf("bucket %d too wide: %d/%d", i, w, lo)
		}
	}
}

func hist(t *testing.T, vals map[time.Duration]int) *hdr.Histogram {
	t.Helper()
	h := iev.NewLatencyHistogram()
	for v, n := range vals {
		for range n {
			if err := h.RecordValue(int64(v)); err != nil {
				t.Fatal(err)
			}
		}
	}
	return h
}

// The fleet p95 is the merged distribution's, not the slowest worker's:
// nine fast workers and one slow one. The slow worker's p95 is 500ms, the
// fleet's is 10ms.
func TestFleetPercentilesMergeHistograms(t *testing.T) {
	m := New(Options{Secret: testSecret, ExpectedWorkers: 10})
	now := time.Unix(1_800_000_000, 0)
	all := iev.NewLatencyHistogram()
	for i := range 10 {
		vals := map[time.Duration]int{10 * time.Millisecond: 1000}
		if i == 9 {
			vals = map[time.Duration]int{500 * time.Millisecond: 100}
		}
		h := hist(t, vals)
		all.Merge(h)
		enc := encodeLatency(h)
		// Through the wire.
		raw, err := proto.Marshal(enc)
		if err != nil {
			t.Fatal(err)
		}
		var back workerv0.LatencyBuckets
		if err := proto.Unmarshal(raw, &back); err != nil {
			t.Fatal(err)
		}
		m.liveLat.add(&back, now)
		m.workers[string(rune('a'+i))] = &workerState{lastHeartbeat: now, progress: &workerv0.ProgressUpdate{WindowP95Nano: h.ValueAtPercentile(95)}}
	}
	f := m.fleetProgressLocked(now)
	near := func(got int64, want int64) bool { return math.Abs(float64(got-want)) <= float64(want)/32 }
	if !near(f.GetP95Nano(), all.ValueAtPercentile(95)) || !near(f.GetP99Nano(), all.ValueAtPercentile(99)) || !near(f.GetP50Nano(), all.ValueAtPercentile(50)) {
		t.Fatalf("fleet p50/p95/p99 %d/%d/%d, merged %d/%d/%d", f.GetP50Nano(), f.GetP95Nano(), f.GetP99Nano(), all.ValueAtPercentile(50), all.ValueAtPercentile(95), all.ValueAtPercentile(99))
	}
	if f.GetP95MaxNano() < int64(400*time.Millisecond) || f.GetP95Nano() > int64(20*time.Millisecond) {
		t.Fatalf("worst worker p95 %d, fleet p95 %d", f.GetP95MaxNano(), f.GetP95Nano())
	}
	if f.GetLatencySamples() != 9100 {
		t.Fatalf("samples %d", f.GetLatencySamples())
	}
	// The window rolls: eleven seconds later nothing is left.
	if _, _, _, n := m.liveLat.percentiles(now.Add(11 * time.Second)); n != 0 {
		t.Fatalf("stale samples %d", n)
	}
}

// Two progress windows between heartbeats both reach the controller, once.
func TestWorkerSendsEachWindowOnce(t *testing.T) {
	s := &workerSession{}
	s.progress.Store(&workerv0.ProgressUpdate{})
	s.noteProgress(run.Progress{WindowLatency: map[int]uint64{liveBucket(int64(time.Millisecond)): 10}})
	s.noteProgress(run.Progress{WindowLatency: map[int]uint64{liveBucket(int64(2 * time.Millisecond)): 5}})
	hb := s.heartbeat().GetHeartbeat()
	var n uint64
	for _, c := range hb.GetProgress().GetWindowLatency().GetCounts() {
		n += c
	}
	if n != 15 {
		t.Fatalf("sent %d samples, want 15", n)
	}
	if again := s.heartbeat().GetHeartbeat().GetProgress().GetWindowLatency(); again != nil {
		t.Fatal("a window was sent twice")
	}
}

// encodeLatency turns an HDR histogram into LatencyBuckets, each HDR bar
// going whole to the bucket of its midpoint. Nil for an empty histogram.
func encodeLatency(h *hdr.Histogram) *workerv0.LatencyBuckets {
	if h == nil || h.TotalCount() == 0 {
		return nil
	}
	counts := map[int]uint64{}
	maxIdx := 0
	for _, bar := range h.Distribution() {
		if bar.Count <= 0 {
			continue
		}
		idx := liveBucket(bar.From + (bar.To-bar.From)/2)
		counts[idx] += uint64(bar.Count)
		maxIdx = max(maxIdx, idx)
	}
	out := &workerv0.LatencyBuckets{}
	prev := 0
	for i := 0; i <= maxIdx; i++ {
		if c := counts[i]; c > 0 {
			out.IndexDeltas = append(out.IndexDeltas, uint32(i-prev))
			out.Counts = append(out.Counts, c)
			prev = i
		}
	}
	return out
}
