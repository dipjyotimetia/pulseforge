package correlator

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

// Deliveries nobody awaits are evicted after the TTL instead of being held
// for the life of the process.
func TestUnmatchedDeliveriesExpire(t *testing.T) {
	e := New()
	now := time.Unix(1000, 0)
	e.now = func() time.Time { return now }
	e.SetTTL(time.Minute)
	for i := range 100 {
		if !e.Deliver(fmt.Sprintf("k%d", i), []byte("payload")) {
			t.Fatal("deliver refused")
		}
	}
	// Within the TTL a late Await still matches.
	now = now.Add(30 * time.Second)
	if p, err := e.Await(context.Background(), "k0", 0); err != nil || string(p) != "payload" {
		t.Fatalf("await within ttl: %q %v", p, err)
	}
	// Past it, the next delivery sweeps the rest out.
	now = now.Add(2 * time.Minute)
	e.Deliver("fresh", []byte("x"))
	keys, queued := 0, e.queued.Load()
	for i := range e.shards {
		e.shards[i].mu.Lock()
		keys += len(e.shards[i].queues)
		e.shards[i].mu.Unlock()
	}
	if keys != 1 || queued != cost([]byte("x")) {
		t.Fatalf("after ttl: %d keys, %d bytes queued", keys, queued)
	}
	if st := e.Stats(); st.Stale != 99 {
		t.Fatalf("stale %d, want 99", st.Stale)
	}
	// An expired payload is not handed to a late Await, even before a sweep.
	e.Deliver("late", []byte("y"))
	now = now.Add(2 * time.Minute)
	if _, err := e.Await(context.Background(), "late", 0); !errors.Is(err, ErrTimeout) {
		t.Fatalf("expired payload matched: %v", err)
	}
}
