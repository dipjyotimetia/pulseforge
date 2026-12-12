package grpcadapter

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
)

// Regression: the reflection fetch that ops share does not run under the
// first op's context. Before, when that op timed out the fetch failed with
// it and every op waiting on the same schema was rejected.
func TestReflectionFetchOutlivesFirstOp(t *testing.T) {
	c := &reflectionCache{fetch: func(ctx context.Context, _ *grpc.ClientConn, _ string) (*schema, error) {
		select {
		case <-time.After(300 * time.Millisecond):
			return &schema{}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	short, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	firstErr := make(chan error, 1)
	go func() {
		_, err := c.get(short, "k", nil, "svc")
		firstErr <- err
	}()
	time.Sleep(10 * time.Millisecond) // the first op owns the fetch
	long, cancelLong := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancelLong()
	s, err := c.get(long, "k", nil, "svc")
	if err != nil || s == nil {
		t.Fatalf("second op: schema %v err %v; it failed with the first op's deadline", s, err)
	}
	if err := <-firstErr; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first op err = %v, want its own deadline", err)
	}
}

// Regression: Prepare swaps the reflection cache while ops read it. Before,
// Prepare overwrote the cache struct (its mutex included) under a.mu while
// describe used it without a.mu, which -race reports.
func TestPrepareWhileReflectingIsRaceFree(t *testing.T) {
	addr := startHealth(t, true)
	a := New()
	if err := a.Prepare(context.Background(), nil, nil); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for ctx.Err() == nil {
				_, _ = a.Execute(ctx, "s", jsonOp(addr, nil))
			}
		})
	}
	wg.Go(func() {
		for ctx.Err() == nil {
			_ = a.Prepare(context.Background(), nil, nil)
		}
	})
	wg.Wait()
}
