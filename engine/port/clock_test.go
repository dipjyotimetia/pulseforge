package port

import (
	"context"
	"testing"
	"time"
)

func TestVirtualSleepAdvances(t *testing.T) {
	c := NewVirtual(10)
	if err := c.Sleep(context.Background(), 25*time.Nanosecond); err != nil {
		t.Fatal(err)
	}
	if got := c.Mono(); got != 35 {
		t.Fatalf("mono = %d, want 35", got)
	}
}

func TestVirtualSleepHonoursCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	c := NewVirtual(0)
	if err := c.Sleep(ctx, time.Second); err == nil {
		t.Fatal("expected cancellation")
	}
	if c.Mono() != 0 {
		t.Fatalf("cancelled sleep moved the clock to %d", c.Mono())
	}
}

func TestSystemMonoDoesNotGoBackwards(t *testing.T) {
	c := NewSystem()
	a := c.Mono()
	b := c.Mono()
	if b < a {
		t.Fatalf("mono moved backwards: %d then %d", a, b)
	}
}
