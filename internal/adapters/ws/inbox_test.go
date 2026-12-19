package ws

import (
	"context"
	"testing"
	"time"
)

// The inbox starts empty, keeps FIFO order, holds at most inboxSize
// messages (the reader then waits, so the server sees backpressure) and
// lets the reader go on once an op takes one.
func TestInboxBoundedAndGrowing(t *testing.T) {
	b := newInbox()
	if cap(b.q) != 0 {
		t.Fatalf("new inbox holds %d slots", cap(b.q))
	}
	ctx := context.Background()
	for i := range inboxSize {
		if !b.push(ctx, inbound{typ: 1, data: []byte{byte(i)}}) {
			t.Fatal("push refused below the bound")
		}
	}
	full := make(chan bool, 1)
	go func() { full <- b.push(ctx, inbound{data: []byte("last")}) }()
	select {
	case <-full:
		t.Fatal("push past inboxSize did not wait")
	case <-time.After(50 * time.Millisecond):
	}
	m, ok := b.pop()
	if !ok || m.data[0] != 0 {
		t.Fatalf("pop %v %v, want the first message", m, ok)
	}
	if !<-full {
		t.Fatal("waiting push failed after a pop")
	}
	for i := 1; i < inboxSize; i++ {
		if m, ok := b.pop(); !ok || m.data[0] != byte(i) {
			t.Fatalf("message %d out of order: %v", i, m.data)
		}
	}
	if m, ok := b.pop(); !ok || string(m.data) != "last" {
		t.Fatalf("last message %q", m.data)
	}
	if _, ok := b.pop(); ok {
		t.Fatal("pop from an empty inbox")
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	for range inboxSize {
		b.push(ctx, inbound{})
	}
	if b.push(cctx, inbound{}) {
		t.Fatal("push into a full inbox with an ended context succeeded")
	}
}
