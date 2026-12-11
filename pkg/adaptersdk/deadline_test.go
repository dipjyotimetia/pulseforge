package adaptersdk

import (
	"context"
	"testing"
	"time"
)

func TestOpContextHonoursDeadline(t *testing.T) {
	ctx, cancel := opContext(context.Background(), time.Now().Add(-2*time.Second).UnixNano())
	defer cancel()
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("a past deadline did not end the operation")
	}
	ctx2, cancel2 := opContext(context.Background(), 12345)
	defer cancel2()
	if _, ok := ctx2.Deadline(); ok {
		t.Fatal("a small monotonic offset must not become a deadline")
	}
}
