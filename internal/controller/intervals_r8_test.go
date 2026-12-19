package controller

import (
	"fmt"
	"maps"
	"testing"
	"time"

	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
)

// flatWorker is n one-second intervals from start, each with ops requests
// and the given gauges.
func flatWorker(start time.Time, n int, ops uint64, gauges map[string]uint64) []*evidencev0.IntervalSnapshot {
	var out []*evidencev0.IntervalSnapshot
	for i := range n {
		c := map[string]uint64{"ops.total": ops}
		maps.Copy(c, gauges)
		out = append(out, &evidencev0.IntervalSnapshot{
			StartUnixNano: start.Add(time.Duration(i) * time.Second).UnixNano(),
			EndUnixNano:   start.Add(time.Duration(i+1) * time.Second).UnixNano(),
			Counters:      &evidencev0.Counters{Values: c},
		})
	}
	return out
}

// edgeWorker sends a flat 100/s in intervals with the given edges (ms
// after start): the worker's interval timer jitters around its period.
func edgeWorker(start time.Time, edgesMs []int) []*evidencev0.IntervalSnapshot {
	var out []*evidencev0.IntervalSnapshot
	for i := 0; i+1 < len(edgesMs); i++ {
		st, en := edgesMs[i], edgesMs[i+1]
		out = append(out, &evidencev0.IntervalSnapshot{
			StartUnixNano: start.Add(time.Duration(st) * time.Millisecond).UnixNano(),
			EndUnixNano:   start.Add(time.Duration(en) * time.Millisecond).UnixNano(),
			Counters:      &evidencev0.Counters{Values: map[string]uint64{"ops.total": uint64(en-st) / 10}},
		})
	}
	return out
}

// Two workers each sending a flat 100/s are a flat 200/s. One cuts its
// intervals on the bucket edges; the other half a second off, with its
// timer jittering by 40 ms. Placing each snapshot whole by its midpoint
// put two of its snapshots in some buckets and none in others (100, 300,
// ...); splitting by overlap keeps the series flat.
func TestMergeIntervalsMisalignedWorkersStayFlat(t *testing.T) {
	origin := time.Unix(1_700_000_000, 0)
	var aligned, jittered []int
	for k := 0; k <= 10; k++ {
		aligned = append(aligned, 1000*k)
	}
	for k := 0; k <= 9; k++ {
		j := []int{40, -40, -40, 40}[k%4]
		jittered = append(jittered, 500+1000*k+j)
	}
	got, err := MergeIntervals([]IntervalPart{{Snapshots: edgeWorker(origin, aligned)}, {Snapshots: edgeWorker(origin, jittered)}}, origin.UnixNano())
	if err != nil {
		t.Fatal(err)
	}
	var sum, want uint64
	for i := 0; i+1 < len(jittered); i++ {
		want += uint64(jittered[i+1]-jittered[i]) / 10
	}
	want += 1000
	for i, snap := range got {
		v := snap.GetCounters().GetValues()["ops.total"]
		sum += v
		if i == 0 || i >= 9 {
			continue // the jittered worker ramps in and out
		}
		if v < 199 || v > 201 {
			t.Errorf("bucket %d ops.total %d, want 200 (+-1 for rounding)", i, v)
		}
	}
	if sum != want {
		t.Fatalf("series sums to %d, want %d", sum, want)
	}
}

// Gauges are levels: each worker's latest reading in a bucket, summed over
// workers, never summed over the snapshots a misaligned worker has in a
// bucket. Peaks sum across workers and take the max over a worker's
// snapshots.
func TestMergeIntervalsGauges(t *testing.T) {
	origin := time.Unix(1_700_000_000, 0)
	a := flatWorker(origin, 4, 10, map[string]uint64{"in_flight": 7, "vus": 3, "active.s": 2, "in_flight_peak": 9})
	b := flatWorker(origin.Add(500*time.Millisecond), 4, 10, map[string]uint64{"in_flight": 5, "vus": 4, "active.s": 1, "in_flight_peak": 6})
	// b's second snapshot has a higher peak; it overlaps bucket 1 and 2.
	b[1].Counters.Values["in_flight_peak"] = 20
	got, err := MergeIntervals([]IntervalPart{{Snapshots: a}, {Snapshots: b}}, origin.UnixNano())
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i < 4; i++ {
		c := got[i].GetCounters().GetValues()
		if c["in_flight"] != 12 || c["vus"] != 7 || c["active.s"] != 3 {
			t.Errorf("bucket %d gauges %v, want in_flight 12, vus 7, active.s 3", i, c)
		}
	}
	if p := got[2].GetCounters().GetValues()["in_flight_peak"]; p != 29 {
		t.Errorf("bucket 2 in_flight_peak %d, want 29 (9 + max(20, 6))", p)
	}
	if p := got[1].GetCounters().GetValues()["in_flight_peak"]; p != 29 {
		t.Errorf("bucket 1 in_flight_peak %d, want 29", p)
	}
}

// Rounding never loses or invents a request: every snapshot's split sums
// to its count, whatever the misalignment.
func TestMergeIntervalsSplitIsExact(t *testing.T) {
	origin := time.Unix(1_700_000_000, 0)
	var parts []IntervalPart
	var want uint64
	for w := range 7 {
		off := time.Duration(w*137) * time.Millisecond
		snaps := flatWorker(origin.Add(off), 13, uint64(97+w), nil)
		want += uint64(13 * (97 + w))
		parts = append(parts, IntervalPart{Snapshots: snaps, Worker: fmt.Sprint(w)})
	}
	got, err := MergeIntervals(parts, origin.UnixNano())
	if err != nil {
		t.Fatal(err)
	}
	var sum uint64
	perWorker := map[string]uint64{}
	for _, snap := range got {
		for k, v := range snap.GetCounters().GetValues() {
			if k == "ops.total" {
				sum += v
			} else {
				perWorker[k] += v
			}
		}
	}
	if sum != want {
		t.Fatalf("split sums to %d, want %d", sum, want)
	}
	for w := range 7 {
		if got := perWorker[WorkerCounterKey(fmt.Sprint(w), "ops.total")]; got != uint64(13*(97+w)) {
			t.Fatalf("worker %d per-worker sum %d", w, got)
		}
	}
}

// The longest GC pause is a per-process duration: merged over workers it
// is the largest one, not their sum (M1). Open files still add up.
func TestMergeIntervalsGCPauseIsMaxAcrossWorkers(t *testing.T) {
	origin := time.Unix(1_700_000_000, 0)
	a := flatWorker(origin, 3, 10, map[string]uint64{"gen_gc_pause_max_nano": 3_000_000, "gen_open_files": 40})
	b := flatWorker(origin, 3, 10, map[string]uint64{"gen_gc_pause_max_nano": 5_000_000, "gen_open_files": 60})
	got, err := MergeIntervals([]IntervalPart{{Snapshots: a}, {Snapshots: b}}, origin.UnixNano())
	if err != nil {
		t.Fatal(err)
	}
	for i, snap := range got {
		c := snap.GetCounters().GetValues()
		if c["gen_gc_pause_max_nano"] != 5_000_000 {
			t.Errorf("bucket %d gc pause %d, want 5ms (the larger worker's)", i, c["gen_gc_pause_max_nano"])
		}
		if c["gen_open_files"] != 100 {
			t.Errorf("bucket %d open files %d, want 100", i, c["gen_open_files"])
		}
	}
}

// A count split over the buckets it overlaps rounds each bucket's share to
// the nearest count, so the remainder is not always in the last bucket,
// and the shares still sum to the count (M2).
func TestSplitCountRoundsAndConserves(t *testing.T) {
	// 10 over three equal thirds: 3.33, 3.33, 3.33 -> 3, 4, 3 (cumulative
	// 3.33 -> 3, 6.67 -> 7, 10), not 3, 3, 4.
	var shares []uint64
	var prev uint64
	for _, cum := range []int64{1, 2, 3} {
		c := splitCount(10, cum, 3)
		shares = append(shares, c-prev)
		prev = c
	}
	if fmt.Sprint(shares) != "[3 4 3]" {
		t.Fatalf("shares %v, want [3 4 3]", shares)
	}
	for v := uint64(0); v < 50; v++ {
		for total := int64(1); total < 23; total++ {
			var sum, last uint64
			for cum := int64(0); cum <= total; cum++ {
				c := splitCount(v, cum, total)
				if c < last {
					t.Fatalf("splitCount(%d, %d, %d) = %d decreased from %d", v, cum, total, c, last)
				}
				sum += c - last
				last = c
			}
			if sum != v {
				t.Fatalf("v %d total %d: shares sum to %d", v, total, sum)
			}
		}
	}
	// The largest counts do not overflow the rounding (Div64 would panic).
	if got := splitCount(^uint64(0), 1<<62-1, 1<<62); got == 0 {
		t.Fatal("near-whole share of the largest count is 0")
	}
}
