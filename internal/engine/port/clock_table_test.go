package port

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSystemSleep(t *testing.T) {
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	tests := []struct {
		name string
		ctx  context.Context
		d    time.Duration
		want error
	}{
		{name: "zero", ctx: t.Context(), d: 0},
		{name: "negative is zero", ctx: t.Context(), d: -time.Hour},
		{name: "short", ctx: t.Context(), d: time.Millisecond},
		{name: "cancelled before", ctx: cancelled, d: time.Hour, want: context.Canceled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := NewSystem()
			before := c.Mono()
			err := c.Sleep(tt.ctx, tt.d)
			if !errors.Is(err, tt.want) {
				t.Fatalf("Sleep = %v, want %v", err, tt.want)
			}
			if tt.want == nil && tt.d > 0 && c.Mono()-before < int64(tt.d) {
				t.Fatalf("slept %dns, want at least %v", c.Mono()-before, tt.d)
			}
		})
	}
}

func TestSystemSleepCancelledDuringWait(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- NewSystem().Sleep(ctx, time.Hour) }()
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Sleep = %v, want context.Canceled", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Sleep did not return after cancel")
	}
}

func TestVirtualAdvance(t *testing.T) {
	tests := []struct {
		name  string
		steps []time.Duration
		want  int64
	}{
		{name: "none", want: 100},
		{name: "forward", steps: []time.Duration{5, 10}, want: 115},
		{name: "negative ignored", steps: []time.Duration{5, -50, 1}, want: 106},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := NewVirtual(100)
			for _, d := range tt.steps {
				v.Advance(d)
			}
			if got := v.Mono(); got != tt.want {
				t.Fatalf("Mono = %d, want %d", got, tt.want)
			}
		})
	}
}
