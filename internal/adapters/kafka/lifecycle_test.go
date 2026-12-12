package kafka

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// A delivery blocked on a reader that stopped reading ends when the broker
// closes, even though the consumer's context is still live.
func TestMemoryCloseEndsBlockedDelivery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := NewMemory()
		ctx := t.Context()
		if _, err := b.Produce(ctx, Record{Topic: "t", Value: []byte("v")}); err != nil {
			t.Fatal(err)
		}
		ch, err := b.Consume(ctx, "t", "g")
		if err != nil {
			t.Fatal(err)
		}
		// Wait for the delivery to block on its send before closing.
		synctest.Wait()
		if err := b.Close(); err != nil {
			t.Fatal(err)
		}
		deadline := time.After(5 * time.Second)
		for {
			select {
			case _, ok := <-ch:
				if !ok {
					return
				}
			case <-deadline:
				t.Fatal("delivery channel not closed after broker Close")
			}
		}
	})
}

func TestMemoryConsumeErrors(t *testing.T) {
	b := NewMemory()
	if _, err := b.Consume(t.Context(), " ", "g"); err == nil {
		t.Fatal("blank topic accepted")
	}
	_ = b.Close()
	if err := b.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := b.Consume(t.Context(), "t", ""); !errors.Is(err, errBrokerClosed) {
		t.Fatalf("Consume after Close = %v", err)
	}
	if _, err := b.Produce(t.Context(), Record{Topic: "t"}); !errors.Is(err, errBrokerClosed) {
		t.Fatalf("Produce after Close = %v", err)
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := NewMemory().Produce(cancelled, Record{Topic: "t"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Produce with a done context = %v", err)
	}
}
