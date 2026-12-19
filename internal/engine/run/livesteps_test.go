package run

import (
	"testing"

	iev "github.com/dipjyotimetia/typhon/internal/evidence"
)

// Per-step live latency is kept only when asked for, by metric id, in
// live buckets, and each window is handed out once.
func TestLiveWindowSteps(t *testing.T) {
	off := newLiveWindow()
	off.observe(1e6, true, 1)
	if off.takeSteps() != nil {
		t.Fatal("per-step latency kept while off")
	}
	l := newLiveWindow()
	l.steps = make(map[uint32]map[int]uint64)
	l.observe(1e6, true, 1)
	l.observe(1e6, false, 1)
	l.observe(5e6, true, 2)
	l.observe(5e6, true, 0) // a step with no metric
	got := l.takeSteps()
	if len(got) != 2 || got[1][iev.LiveBucket(1e6)] != 2 || got[2][iev.LiveBucket(5e6)] != 1 {
		t.Fatalf("steps %v", got)
	}
	if l.takeSteps() != nil {
		t.Fatal("window handed out twice")
	}
	if ops, _, _ := l.take(winTick); ops != 4 {
		t.Fatalf("fleet window ops %d", ops)
	}
}

// The OnProgress window's latency is kept in live buckets only when asked
// for and handed out once; take swaps its histogram out and reads the
// window's p95 from it, and the next window starts empty.
func TestLiveWindowLatency(t *testing.T) {
	off := newLiveWindow()
	off.observe(1e6, true, 0)
	if off.takeWindow() != nil {
		t.Fatal("window latency kept while off")
	}
	l := newLiveWindow()
	l.win = make(map[int]uint64)
	for range 18 {
		l.observe(1e6, true, 0)
	}
	l.observe(50e6, false, 0)
	l.observe(50e6, true, 0)
	got := l.takeWindow()
	if len(got) != 2 || got[iev.LiveBucket(1e6)] != 18 || got[iev.LiveBucket(50e6)] != 2 {
		t.Fatalf("window %v", got)
	}
	if l.takeWindow() != nil {
		t.Fatal("window handed out twice")
	}
	ops, errs, p95 := l.take(winTick)
	if ops != 20 || errs != 1 || p95 < 49e6 {
		t.Fatalf("take: ops %d errs %d p95 %s", ops, errs, p95)
	}
	if ops, _, p95 := l.take(winTick); ops != 0 || p95 != 0 {
		t.Fatalf("second take: ops %d p95 %s", ops, p95)
	}
	l.observe(2e6, true, 0)
	if ops, _, p95 := l.take(winTick); ops != 1 || p95 < 1.9e6 || p95 > 2.1e6 {
		t.Fatalf("after reuse: ops %d p95 %s", ops, p95)
	}
}
