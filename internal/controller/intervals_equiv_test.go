package controller

import (
	"bytes"
	"cmp"
	"fmt"
	"slices"
	"testing"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	iev "github.com/dipjyotimetia/typhon/internal/evidence"
	"google.golang.org/protobuf/proto"
)

// The sparse merge must encode exactly the bytes the dense merge did: the
// same distribution, the same HDR V2 encoding.
func TestMergeIntervalsSparseMatchesDense(t *testing.T) {
	parts := benchParts(t, 7, 5, 4)
	// Uneven data: one worker records nothing in a series, one records a
	// single value at the top of the range, one at the bottom.
	h := iev.NewLatencyHistogram()
	_ = h.RecordValue(iev.HighestTrackableNano)
	_ = h.RecordValue(iev.LowestTrackableNano)
	top, err := iev.ToProto("s00.latency_nano", h)
	if err != nil {
		t.Fatal(err)
	}
	empty, err := iev.ToProto("s01.latency_nano", iev.NewLatencyHistogram())
	if err != nil {
		t.Fatal(err)
	}
	parts[0].Snapshots[2].Histograms = append(parts[0].Snapshots[2].Histograms[:0], top, empty)
	got, err := MergeIntervals(parts, 0)
	if err != nil {
		t.Fatal(err)
	}
	want, err := mergeIntervalsDense(parts, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) {
		t.Fatalf("%d buckets, dense %d", len(got), len(want))
	}
	for i := range want {
		for j, hw := range want[i].GetHistograms() {
			hg := got[i].GetHistograms()[j]
			if hg.GetSeriesKey() != hw.GetSeriesKey() || !bytes.Equal(hg.GetHdrCompressed(), hw.GetHdrCompressed()) {
				t.Fatalf("bucket %d series %s: sparse bytes differ from dense", i, hw.GetSeriesKey())
			}
		}
		if !proto.Equal(got[i], want[i]) {
			t.Fatalf("bucket %d differs:\n got %v\nwant %v", i, got[i], want[i])
		}
	}
}

// mergeIntervalsDense is MergeIntervals as it was before the sparse merge
// (each histogram decoded into a dense counts array and merged densely).
// It is the reference the sparse path is checked against.
func mergeIntervalsDense(parts []IntervalPart, origin int64) ([]*evidencev0.IntervalSnapshot, error) {
	type shifted struct {
		start, end int64
		snap       *evidencev0.IntervalSnapshot
		worker     string
	}
	var all []shifted
	var widths []int64
	for _, p := range parts {
		for _, s := range p.Snapshots {
			if s == nil {
				continue
			}
			st := s.GetStartUnixNano() + int64(p.Offset)
			en := max(s.GetEndUnixNano()+int64(p.Offset), st)
			all = append(all, shifted{st, en, s, p.Worker})
			if en > st {
				widths = append(widths, en-st)
			}
		}
	}
	if len(all) == 0 {
		return nil, nil
	}
	width := int64(10 * time.Second)
	if len(widths) > 0 {
		slices.Sort(widths)
		// The upper median: each worker's last interval is partial.
		width = widths[len(widths)/2]
	}
	if width < int64(time.Millisecond) {
		width = int64(time.Millisecond)
	}
	earliest := all[0].start
	for _, s := range all {
		earliest = min(earliest, s.start)
	}
	// Snapshots from well before the given origin (a worker that started
	// before the shared start, or no origin at all) move the origin back,
	// so no data piles into the first bucket.
	if origin == 0 || earliest < origin-width/2 {
		origin = earliest
	}
	// Place every snapshot first, then build one bucket at a time. A
	// decoded histogram is ~200 KB, so holding every bucket's decoded
	// histograms at once took buckets x series x 200 KB: gigabytes for an
	// hour-long run, hundreds for a day. Only one bucket is decoded now.
	idxs := make([]int, len(all))
	maxIdx := 0
	for i, s := range all {
		mid := s.start + (s.end-s.start)/2
		idx := 0
		if mid > origin {
			idx = int((mid - origin) / width)
		}
		if idx > maxBundleIntervals {
			return nil, fmt.Errorf("controller: interval at %d is too far past the run start", s.start)
		}
		idxs[i] = idx
		maxIdx = max(maxIdx, idx)
	}
	order := make([]int, len(all))
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, b int) int { return cmp.Compare(idxs[a], idxs[b]) })

	out := make([]*evidencev0.IntervalSnapshot, 0, maxIdx+1)
	next := 0
	for idx := 0; idx <= maxIdx; idx++ {
		counters := map[string]uint64{}
		hists := map[string]*hdr.Histogram{}
		var maxEnd int64
		for ; next < len(order) && idxs[order[next]] == idx; next++ {
			s := all[order[next]]
			maxEnd = max(maxEnd, s.end)
			values := s.snap.GetCounters().GetValues()
			for k, v := range values {
				counters[k] += v
			}
			if s.worker != "" {
				for _, k := range perWorkerCounters {
					if v := values[k]; v > 0 {
						counters[WorkerCounterKey(s.worker, k)] += v
					}
				}
			}
			for _, hm := range s.snap.GetHistograms() {
				h, err := iev.Decompress(hm.GetHdrCompressed())
				if err != nil {
					return nil, fmt.Errorf("controller: interval histogram %q: %w", hm.GetSeriesKey(), err)
				}
				key := hm.GetSeriesKey()
				if dst, ok := hists[key]; ok {
					dst.Merge(h)
				} else {
					hists[key] = h
				}
			}
		}
		start := origin + int64(idx)*width
		end := start + width
		if idx == maxIdx && maxEnd > start && maxEnd < end {
			end = maxEnd
		}
		keys := make([]string, 0, len(hists))
		for k := range hists {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		snap := &evidencev0.IntervalSnapshot{
			StartUnixNano: start,
			EndUnixNano:   end,
			Counters:      &evidencev0.Counters{Values: counters},
		}
		for _, k := range keys {
			msg, err := iev.ToProto(k, hists[k])
			if err != nil {
				return nil, err
			}
			snap.Histograms = append(snap.Histograms, msg)
		}
		out = append(out, snap)
	}
	return out, nil
}
