package record

import "testing"

func TestSnapshotWithStoresGaugesInIntervalOnly(t *testing.T) {
	r := New()
	r.Add("ops.total", 3)
	snap := r.SnapshotWith(1, 2, map[string]uint64{"in_flight": 7, "active.browse": 4})
	got := snap.GetCounters().GetValues()
	if got["ops.total"] != 3 || got["in_flight"] != 7 || got["active.browse"] != 4 {
		t.Fatalf("interval counters = %v", got)
	}
	if _, ok := r.Counters()["in_flight"]; ok {
		t.Fatal("a sampled gauge leaked into the run totals")
	}
	if next := r.Snapshot(2, 3).GetCounters().GetValues(); len(next) != 0 {
		t.Fatalf("next interval should start empty, got %v", next)
	}
}
