package port

import (
	"context"
	"sync"
	"time"
)

// Clock is a monotonic time source. Virtual clocks are legal in tests.
type Clock interface {
	// Mono returns monotonic nanoseconds. The origin is clock-defined.
	Mono() int64
	// Sleep waits for d or until ctx is cancelled. A virtual clock advances
	// its reading by d and returns without blocking the wall clock.
	Sleep(ctx context.Context, d time.Duration) error
}

// System is the process monotonic clock, anchored at construction.
type System struct {
	start time.Time
	base  int64
}

// NewSystem anchors a monotonic clock at the current wall time.
func NewSystem() System {
	now := time.Now()
	return System{start: now, base: now.UnixNano()}
}

// Mono reports nanoseconds since the Unix epoch using a monotonic delta from
// construction, so NTP steps cannot move the clock backwards.
func (s System) Mono() int64 {
	return s.base + int64(time.Since(s.start))
}

// Sleep blocks until d elapses or ctx is done.
func (s System) Sleep(ctx context.Context, d time.Duration) error {
	if d < 0 {
		d = 0
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Virtual is a deterministic clock for tests and discrete-event simulation.
type Virtual struct {
	mu  sync.Mutex
	now int64
}

// NewVirtual returns a clock whose Mono reading starts at origin.
func NewVirtual(origin int64) *Virtual {
	return &Virtual{now: origin}
}

// Mono returns the current virtual time.
func (v *Virtual) Mono() int64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.now
}

// Advance moves the clock forward. Negative deltas are ignored.
func (v *Virtual) Advance(d time.Duration) {
	if d < 0 {
		return
	}
	v.mu.Lock()
	v.now += int64(d)
	v.mu.Unlock()
}

// Sleep advances virtual time by d. It does not block.
func (v *Virtual) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	v.Advance(d)
	return nil
}
