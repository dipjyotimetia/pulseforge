package controller

import (
	"sync"
	"testing"
	"time"
)

// Watch streams, /api/status and /metrics share one snapshot per
// statusMaxAge, and an unchanged run keeps the same snapshot pointer.
func TestStatusSnapshotIsShared(t *testing.T) {
	m := New(Options{Secret: testSecret, ExpectedWorkers: 3})
	if err := m.Open(operator(), testPlan("demo", int64(time.Minute), 1)); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_800_000_000, 0)
	first := m.sharedStatus(now)
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if st := m.sharedStatus(now.Add(100 * time.Millisecond)); st != first {
				t.Error("a reader within statusMaxAge got a new snapshot")
			}
		}()
	}
	wg.Wait()
	if st := m.sharedStatus(now.Add(time.Second)); st != first {
		t.Fatal("an unchanged run rebuilt to a new pointer: watchers would resend it")
	}
	if err := m.Start(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	if st := m.sharedStatus(now.Add(2 * time.Second)); st == first || st.GetPhase() != string(PhaseRunning) {
		t.Fatalf("stale snapshot after a phase change: %s", st.GetPhase())
	}
}
