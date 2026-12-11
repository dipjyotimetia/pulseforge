package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/engine/port"
)

// An arrival at or past EndMono is only counted past_end, so the live loop
// must not sleep until its intended time: with a slow scenario that can be
// far beyond the end and would hold the run open. Run waits until the end
// itself and no longer, and the past_end accounting is unchanged.
func TestRunDoesNotWaitForPastEndArrival(t *testing.T) {
	// MaxArrivals is per scenario, so the slow one generates its index 1,
	// 10s out, while the fast one's index 100 lands exactly on the end.
	p := planMany([2]string{"constant:100/s", "Drop"}, [2]string{"constant:0.1/s", "Drop"})
	clock := port.NewVirtual(0)
	end := int64(time.Second)
	misses, err := Run(context.Background(), p, Config{
		MaxArrivals: 101, StartMono: 0, EndMono: end, ExecutorCount: 4, QueueCap: 1024,
	}, clock, func(d Dispatch) { d.Done() })
	if err != nil {
		t.Fatal(err)
	}
	if got := clock.Mono(); got < end || got > end+int64(5*time.Millisecond) {
		t.Fatalf("Run returned at %s, schedule ended at %s", time.Duration(got), time.Duration(end))
	}
	pastEnd := map[uint32]uint64{}
	for _, m := range misses {
		if m.Cause != CausePastEnd {
			t.Fatalf("unexpected miss %+v", m)
		}
		pastEnd[m.Arrival.Scenario] = m.Arrival.Index
	}
	if len(misses) != 2 || pastEnd[0] != 100 || pastEnd[1] != 1 {
		t.Fatalf("past_end misses = %+v, want scenario 0 index 100 and scenario 1 index 1", misses)
	}
}

// Same on the system clock: a 200ms schedule with a 0.2/s side scenario
// (index 1 at 5s) must end near 200ms, not at the caller's deadline.
func TestRunDoesNotWaitForPastEndArrivalSystem(t *testing.T) {
	p := planMany([2]string{"constant:100/s", "Drop"}, [2]string{"constant:0.2/s", "Drop"})
	clock := port.NewSystem()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	start := clock.Mono()
	end := start + int64(200*time.Millisecond)
	t0 := time.Now()
	_, err := Run(ctx, p, Config{
		MaxArrivals: 21, StartMono: start, EndMono: end, ExecutorCount: 4, QueueCap: 1024,
	}, clock, func(d Dispatch) { d.Done() })
	took := time.Since(t0)
	if err != nil || took > 2*time.Second {
		t.Fatalf("200ms schedule: Run took %s, err %v", took, err)
	}
}
