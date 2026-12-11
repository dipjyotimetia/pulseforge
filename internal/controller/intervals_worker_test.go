package controller

import (
	"testing"
	"time"
)

func TestMergeIntervalsKeepsPerWorkerCounts(t *testing.T) {
	start := time.Unix(1_800_000_000, 0)
	parts := []IntervalPart{
		{Snapshots: workerSeries(t, start, 3, 10, time.Millisecond), Worker: "a"},
		{Snapshots: workerSeries(t, start, 3, 4, time.Millisecond), Worker: "b"},
	}
	ivs, err := MergeIntervals(parts, start.UnixNano())
	if err != nil {
		t.Fatal(err)
	}
	if len(ivs) != 3 {
		t.Fatalf("got %d buckets, want 3", len(ivs))
	}
	for i, iv := range ivs {
		c := iv.GetCounters().GetValues()
		if c["ops.total"] != 14 || c[WorkerCounterKey("a", "ops.total")] != 10 || c[WorkerCounterKey("b", "ops.total")] != 4 {
			t.Fatalf("bucket %d counters = %v", i, c)
		}
		if _, ok := c[WorkerCounterKey("a", "ops.failed")]; ok {
			t.Fatalf("bucket %d has a zero per-worker key: %v", i, c)
		}
	}
}
