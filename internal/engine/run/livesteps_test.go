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
