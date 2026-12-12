package kafka

import (
	"context"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
)

// slowCloseBroker's Close blocks until release is closed, as franz-go's
// does while it leaves consumer groups.
type slowCloseBroker struct {
	Broker
	closing chan struct{}
	release chan struct{}
}

func (b *slowCloseBroker) Close() error {
	close(b.closing)
	<-b.release
	return nil
}

// Regression: closing a broker happens outside the handler's lock, so a
// slow close does not hold up every outcome (scrub takes the lock) or a
// Prepare.
func TestBrokerClosedOutsideLock(t *testing.T) {
	for _, tt := range []struct {
		name  string
		close func(*handler)
	}{
		{name: "shutdown", close: func(h *handler) { _, _ = h.Shutdown(context.Background(), &adapterv0.ShutdownRequest{}) }},
		{name: "prepare", close: func(h *handler) {
			_, _ = h.Prepare(context.Background(), &adapterv0.PrepareRequest{Config: map[string]string{"broker": "memory"}})
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := &slowCloseBroker{Broker: NewMemory(), closing: make(chan struct{}), release: make(chan struct{})}
			h := newHandler(b)
			// Prepare(memory) closes only a franz broker it replaces.
			h.mode = "franz"
			closed := make(chan struct{})
			go func() {
				tt.close(h)
				close(closed)
			}()
			<-b.closing
			done := make(chan struct{})
			go func() {
				h.scrub([]byte("x"))
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				close(b.release)
				t.Fatal("scrub waited for the broker to close")
			}
			close(b.release)
			<-closed
		})
	}
}
