package record

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// A snapshot encodes its interval histograms outside the recorder lock.
// Encoding one costs ~0.3 ms, so a plan with a few hundred series held the
// lock for tens of milliseconds every interval, and every request and the
// scheduler's timing thread waited behind it (a scheduler-lag spike once an
// interval). Here a hot-path Observe must never wait for most of a
// snapshot.
func TestSnapshotEncodesOutsideLock(t *testing.T) {
	r := New()
	for i := range 300 {
		r.Observe(fmt.Sprintf("series.%d", i), int64(1_000_000+i))
	}
	var stop atomic.Bool
	var worst atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		for !stop.Load() {
			t0 := time.Now()
			r.Observe("series.0", 2_000_000)
			if d := int64(time.Since(t0)); d > worst.Load() {
				worst.Store(d)
			}
		}
	}()
	t0 := time.Now()
	snap := r.Snapshot(0, 1)
	took := time.Since(t0)
	stop.Store(true)
	<-done
	if len(snap.GetHistograms()) < 300 {
		t.Fatalf("snapshot has %d histograms, want 300", len(snap.GetHistograms()))
	}
	if w := time.Duration(worst.Load()); w > took/4 {
		t.Fatalf("an Observe waited %s during a %s snapshot: the snapshot holds the lock while it encodes", w, took)
	}
}

// Interval histograms are reused after a snapshot, and the next interval
// starts empty.
func TestSnapshotReusesResetHistograms(t *testing.T) {
	r := New()
	r.Observe("a", 5_000)
	first := r.Snapshot(0, 1)
	if len(first.GetHistograms()) != 1 {
		t.Fatalf("first snapshot %d histograms", len(first.GetHistograms()))
	}
	if len(r.spare) != 1 {
		t.Fatalf("spares %d, want 1", len(r.spare))
	}
	r.Observe("b", 7_000)
	if len(r.spare) != 0 {
		t.Fatal("spare histogram not reused")
	}
	if h := r.intervalHistograms["b"]; h.TotalCount() != 1 || h.Max() < 7_000 || h.Min() > 7_000 {
		t.Fatalf("reused histogram carries old data: count %d min %d", h.TotalCount(), h.Min())
	}
	if got := r.histograms["a"].TotalCount(); got != 1 {
		t.Fatalf("run-total count %d", got)
	}
}
