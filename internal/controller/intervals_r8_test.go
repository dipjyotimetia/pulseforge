package controller

import (
	"fmt"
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
		for k, v := range gauges {
			c[k] = v
		}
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
