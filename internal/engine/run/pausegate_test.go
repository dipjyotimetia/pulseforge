package run

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Paused users wait on one broadcast instead of each polling: all of them
// resume together when the pause ends, and none while it lasts.
func TestPauseGateBroadcastsResume(t *testing.T) {
	var paused atomic.Bool
	paused.Store(true)
	var polls atomic.Int64
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	g := newPauseGate(ctx, func() bool { polls.Add(1); return paused.Load() })
	const users = 1000
	var resumed atomic.Int64
	var wg sync.WaitGroup
	for range users {
		wg.Go(func() {
			ch, ok := g.wait()
			if !ok {
				t.Error("not paused")
				return
			}
			<-ch
			resumed.Add(1)
		})
	}
	time.Sleep(50 * time.Millisecond)
	if n := resumed.Load(); n != 0 {
		t.Fatalf("%d users resumed during the pause", n)
	}
	paused.Store(false)
	wg.Wait()
	if _, ok := g.wait(); ok {
		t.Fatal("still paused after resume")
	}
	// One poller, not one per user: about 50ms/10ms polls, not 1000s.
	if n := polls.Load(); n > 50 {
		t.Fatalf("%d polls of Pause for %d users", n, users)
	}
}
