package cli

import (
	"context"
	"io"
	"testing"
	"time"
)

func TestLingerEndsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		lingerAfterVerdict(ctx, io.Discard, time.Hour)
		close(done)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("linger did not end when the context was cancelled")
	}
	start := time.Now()
	lingerAfterVerdict(context.Background(), io.Discard, 0)
	if time.Since(start) > time.Second {
		t.Fatal("zero linger must return at once")
	}
}
