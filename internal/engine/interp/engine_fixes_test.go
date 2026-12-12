package interp

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/port"
)

// hangAdapter never answers: it returns only when the call's context ends.
type hangAdapter struct {
	nopAdapter
	deadline chan time.Duration
}

func (h hangAdapter) Execute(ctx context.Context, req port.ExecuteRequest) (*adapterv0.Outcome, error) {
	if d, ok := ctx.Deadline(); ok {
		h.deadline <- time.Until(d)
	} else {
		h.deadline <- -1
	}
	<-ctx.Done()
	return &adapterv0.Outcome{OpId: req.OpID, Status: adapterv0.Status_TIMEOUT}, nil
}

// An op step without a timeout is bounded by the session's default, so a
// target that never answers fails the op instead of hanging the journey.
func TestDefaultOpTimeoutBoundsUntimedSteps(t *testing.T) {
	synctest.Test(t, testDefaultOpTimeoutBoundsUntimedSteps)
}

func testDefaultOpTimeoutBoundsUntimedSteps(t *testing.T) {
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_OP, Kind: "http", FailureClass: 1},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	ad := hangAdapter{deadline: make(chan time.Duration, 1)}
	done := make(chan Result, 1)
	go func() {
		res, _ := Execute(context.Background(), Request{Plan: plan, Adapter: ad, OpTimeout: 50 * time.Millisecond})
		done <- res
	}()
	if d := <-ad.deadline; d != 50*time.Millisecond {
		t.Fatalf("op context deadline in %s, want 50ms", d)
	}
	select {
	case res := <-done:
		if res.Status != StatusFailed {
			t.Fatalf("status %s, want failed", res.Status)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("journey hung on a target that never answers")
	}

	// Zero selects the 60s default; negative leaves the op unbounded.
	ad = hangAdapter{deadline: make(chan time.Duration, 1)}
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _, _ = Execute(ctx, Request{Plan: plan, Adapter: ad}) }()
	if d := <-ad.deadline; d != DefaultOpTimeout {
		t.Fatalf("default deadline in %s, want %s", d, DefaultOpTimeout)
	}
	cancel()
	ad = hangAdapter{deadline: make(chan time.Duration, 1)}
	ctx, cancel = context.WithCancel(context.Background())
	go func() { _, _ = Execute(ctx, Request{Plan: plan, Adapter: ad, OpTimeout: -1}) }()
	if d := <-ad.deadline; d != -1 {
		t.Fatalf("OpTimeout<0 set a deadline in %s", d)
	}
	cancel()
}

func TestPauseRangeIsDeterministicAndInRange(t *testing.T) {
	lo, hi := time.Second, 3*time.Second
	plan := basePlan(
		&planv0.Step{Opcode: planv0.Opcode_PAUSE, TimeoutNano: int64(lo), Kind: PauseRangeKind(hi)},
		&planv0.Step{Opcode: planv0.Opcode_END},
	)
	pause := func(arrival int64) time.Duration {
		clock := port.NewVirtual(0)
		res, err := Execute(context.Background(), Request{Plan: plan, Clock: clock, Seed: 7, ArrivalIndex: arrival})
		if err != nil || res.Status != StatusCompleted {
			t.Fatalf("status %s err %v", res.Status, err)
		}
		return time.Duration(clock.Mono())
	}
	seen := map[time.Duration]bool{}
	for a := range int64(50) {
		d := pause(a)
		if d < lo || d > hi {
			t.Fatalf("arrival %d paused %s, outside [%s, %s]", a, d, lo, hi)
		}
		if again := pause(a); again != d {
			t.Fatalf("arrival %d paused %s then %s: not deterministic", a, d, again)
		}
		seen[d] = true
	}
	if len(seen) < 40 {
		t.Fatalf("only %d distinct pauses over 50 journeys", len(seen))
	}
	// A plain pause is unchanged.
	plain := basePlan(&planv0.Step{Opcode: planv0.Opcode_PAUSE, TimeoutNano: int64(lo)}, &planv0.Step{Opcode: planv0.Opcode_END})
	clock := port.NewVirtual(0)
	if _, err := Execute(context.Background(), Request{Plan: plain, Clock: clock}); err != nil || time.Duration(clock.Mono()) != lo {
		t.Fatalf("plain pause %s err %v", time.Duration(clock.Mono()), err)
	}
}

// Sessions allocate their capture arena and loop table only when used, and
// size the loop table to the plan.
func TestPoolAllocatesLazily(t *testing.T) {
	pool := NewPool(4, 8, 0)
	s := pool.Get()
	if cap(s.capture) != 0 || len(s.loopRem) != 0 {
		t.Fatalf("fresh session holds a %dB arena and %d loop entries", cap(s.capture), len(s.loopRem))
	}
	pool.Put(s)
	plan := hotPlan()
	plan.Steps[0].LoopBound = 3
	if _, err := Execute(context.Background(), Request{Plan: plan, Pool: pool, Clock: port.NewVirtual(0)}); err != nil {
		t.Fatal(err)
	}
	s = pool.Get()
	if len(s.loopRem) != len(plan.Steps) {
		t.Fatalf("loop table %d entries, want %d", len(s.loopRem), len(plan.Steps))
	}
	pool.Put(s)
}
