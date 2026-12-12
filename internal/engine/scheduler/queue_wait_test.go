package scheduler

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/engine/port"
)

// pollCountingClock is the system clock, counting the 1 ms sleeps the
// Queue policy used to poll with.
type pollCountingClock struct {
	port.System
	polls atomic.Int64
}

func (c *pollCountingClock) Sleep(ctx context.Context, d time.Duration) error {
	if d == time.Millisecond {
		c.polls.Add(1)
	}
	return c.System.Sleep(ctx, d)
}

// Under Queue, an arrival blocked on a full executor queue waits for the
// slot to be released, not on a 1 ms poll of the timing thread, and goes
// out once it is free.
func TestQueueWaitIsSignalledNotPolled(t *testing.T) {
	clock := &pollCountingClock{System: port.NewSystem()}
	start := clock.Mono()
	const hold = 60 * time.Millisecond
	var (
		mu         sync.Mutex
		dispatched []int64
		releasedAt atomic.Int64
		wg         sync.WaitGroup
	)
	_, err := Run(context.Background(), planWith("constant:100/s", "Queue"), Config{
		MaxArrivals: 2, ExecutorCount: 1, QueueCap: 1, StartMono: start, EndMono: start + int64(time.Second),
	}, clock, func(d Dispatch) {
		mu.Lock()
		dispatched = append(dispatched, clock.Mono())
		first := len(dispatched) == 1
		mu.Unlock()
		if !first {
			d.Done()
			return
		}
		// The first journey holds the only slot well past the second
		// arrival's intended time.
		wg.Go(func() {
			time.Sleep(hold)
			releasedAt.Store(clock.Mono())
			d.Done()
		})
	})
	wg.Wait()
	if err != nil {
		t.Fatal(err)
	}
	if len(dispatched) != 2 {
		t.Fatalf("dispatched %d arrivals, want 2", len(dispatched))
	}
	if dispatched[1] < releasedAt.Load() {
		t.Fatal("second arrival went out before the slot was released")
	}
	if n := clock.polls.Load(); n > 0 {
		t.Fatalf("timing thread polled the queue %d times while blocked for %s", n, hold)
	}
}
