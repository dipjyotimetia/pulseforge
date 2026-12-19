package controller

import (
	"math/bits"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
)

// Live fleet latency (see LatencyBuckets in worker.proto): workers send
// each second's latency histogram in a compact log-linear form, and the
// controller adds them into per-second slots and reads fleet percentiles
// over the last liveLatencyWindow.
const (
	// liveSubBits splits each power of two into 1<<liveSubBits buckets.
	liveSubBits = 5
	liveSub     = 1 << liveSubBits
	// liveBuckets covers every int64 value.
	liveBuckets = (64-liveSubBits-1)*liveSub + 2*liveSub
	// liveLatencyWindow is how far back the fleet percentiles reach, in
	// one-second slots.
	liveLatencyWindow = 10 * time.Second
	liveSlots         = int(liveLatencyWindow / time.Second)
)

// liveBucket is the bucket index of v nanoseconds.
func liveBucket(v int64) int {
	if v < 2*liveSub {
		return int(max(v, 0))
	}
	e := bits.Len64(uint64(v)) - (liveSubBits + 1)
	m := int(uint64(v) >> uint(e))
	return (e+1)*liveSub + (m - liveSub)
}

// liveBucketBounds is bucket i's lower bound and width.
func liveBucketBounds(i int) (lo, width int64) {
	if i < 2*liveSub {
		return int64(i), 1
	}
	e := i/liveSub - 1
	m := int64(liveSub + i%liveSub)
	return m << uint(e), int64(1) << uint(e)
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

// liveLatency is the fleet's rolling latency: one slot of bucket counts
// per second of controller time, the last liveSlots kept.
type liveLatency struct {
	slots [liveSlots]struct {
		sec    int64
		counts []uint64
		total  uint64
	}
}

// add folds one worker's window into the slot of second now.
func (l *liveLatency) add(b *workerv0.LatencyBuckets, now time.Time) {
	deltas, counts := b.GetIndexDeltas(), b.GetCounts()
	if len(deltas) == 0 || len(deltas) != len(counts) {
		return
	}
	sec := now.Unix()
	s := &l.slots[int(sec%int64(liveSlots))]
	if s.sec != sec || s.counts == nil {
		if s.counts == nil {
			s.counts = make([]uint64, liveBuckets)
		} else {
			clear(s.counts)
		}
		s.sec, s.total = sec, 0
	}
	idx := 0
	for i, d := range deltas {
		idx += int(d)
		if idx >= liveBuckets {
			return
		}
		s.counts[idx] += counts[i]
		s.total += counts[i]
	}
}

// percentiles reads p50, p95 and p99 over the slots of the last
// liveSlots seconds before now, each the midpoint of its bucket, and the
// sample count. Zeros when the window is empty.
func (l *liveLatency) percentiles(now time.Time) (p50, p95, p99 int64, n uint64) {
	sec := now.Unix()
	var live []int
	for i := range l.slots {
		s := &l.slots[i]
		if s.counts != nil && s.total > 0 && s.sec > sec-int64(liveSlots) && s.sec <= sec {
			live = append(live, i)
			n += s.total
		}
	}
	if n == 0 {
		return 0, 0, 0, 0
	}
	targets := [3]float64{0.50, 0.95, 0.99}
	var out [3]int64
	var seen uint64
	k := 0
	for b := 0; b < liveBuckets && k < len(targets); b++ {
		for _, i := range live {
			seen += l.slots[i].counts[b]
		}
		for k < len(targets) && float64(seen) >= targets[k]*float64(n) && seen > 0 {
			lo, w := liveBucketBounds(b)
			out[k] = lo + w/2
			k++
		}
	}
	return out[0], out[1], out[2], n
}
