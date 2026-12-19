package host

import (
	"context"
	"errors"
	"time"

	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
)

// unixDeadlineFloor is the smallest DeadlineMono treated as a Unix-nano
// timestamp. Smaller values are monotonic offsets from another clock and are
// left to the caller's context.
const unixDeadlineFloor int64 = 1_000_000_000_000_000_000

func operationFrom(req port.ExecuteRequest) *adapterv0.Operation {
	return &adapterv0.Operation{
		OpId:             req.OpID,
		Kind:             req.Kind,
		Payload:          req.Payload,
		DeadlineMonoNano: req.DeadlineMono,
		Captures:         req.Captures,
		TraceContext:     req.Trace,
	}
}

// applyDeadline cancels ctx when deadlineMono passes on clock, then adds grace.
// A nil clock keeps the historical Unix-nano behavior for deadlines at or
// above unixDeadlineFloor and ignores smaller monotonic offsets.
func noCancel() {}

func applyDeadline(ctx context.Context, deadlineMono int64, grace time.Duration, clock port.Clock) (context.Context, context.CancelFunc) {
	if deadlineMono <= 0 {
		return ctx, noCancel
	}
	if clock == nil {
		if deadlineMono < unixDeadlineFloor {
			return ctx, func() {}
		}
		return context.WithDeadline(ctx, time.Unix(0, deadlineMono).Add(grace))
	}
	remain := max(time.Duration(deadlineMono-clock.Mono())+grace, 0)
	// The interpreter already bounds the call by the op's timeout. A
	// second timer and context for the same deadline cost an allocation,
	// a timer and a child registration on the parent per op, so keep the
	// caller's context when it already ends no later than this.
	if dl, ok := ctx.Deadline(); ok && time.Until(dl) <= remain {
		return ctx, noCancel
	}
	return context.WithTimeout(ctx, remain)
}

func outcomeFromCtx(ctx context.Context, req port.ExecuteRequest, clock port.Clock) *adapterv0.Outcome {
	return outcomeFromCtxAt(ctx, req, clock, 0)
}

// outcomeFromCtxAt is the outcome of an op whose context ended. dispatched
// is when the op was handed to the adapter on the host clock; zero means it
// never was (it ended while waiting for a credit or a stream), and the end
// time is used. Keeping the real dispatch time makes a timeout show up as
// service time, not as scheduler lag with a service time of zero.
func outcomeFromCtxAt(ctx context.Context, req port.ExecuteRequest, clock port.Clock, dispatched int64) *adapterv0.Outcome {
	st := adapterv0.Status_CANCELLED
	class := "cancelled"
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		st = adapterv0.Status_TIMEOUT
		class = "timeout"
	}
	msg := "context done"
	if err := ctx.Err(); err != nil {
		msg = err.Error()
	}
	now := monoNow(clock)
	if dispatched <= 0 || dispatched > now {
		dispatched = now
	}
	return &adapterv0.Outcome{
		OpId:               req.OpID,
		Status:             st,
		ErrorClass:         class,
		ErrorMessage:       msg,
		DispatchedMonoNano: dispatched,
		CompletedMonoNano:  now,
	}
}

func faultOutcome(req port.ExecuteRequest, msg string, clock port.Clock) *adapterv0.Outcome {
	return faultOutcomeAt(req, msg, clock, 0)
}

// faultOutcomeAt is an adapter fault for an op dispatched at dispatched
// (zero: never dispatched, use the fault time).
func faultOutcomeAt(req port.ExecuteRequest, msg string, clock port.Clock, dispatched int64) *adapterv0.Outcome {
	now := monoNow(clock)
	if dispatched <= 0 || dispatched > now {
		dispatched = now
	}
	return &adapterv0.Outcome{
		OpId:               req.OpID,
		Status:             adapterv0.Status_ADAPTER_FAULT,
		ErrorClass:         "adapter_fault",
		ErrorMessage:       msg,
		DispatchedMonoNano: dispatched,
		CompletedMonoNano:  now,
	}
}

// monoNow reads clock, or wall-clock Unix nanos when clock is nil.
func monoNow(clock port.Clock) int64 {
	if clock != nil {
		return clock.Mono()
	}
	return time.Now().UnixNano()
}

// rebase moves an outcome's timestamps onto the host clock when the adapter
// stamped them from a different clock. before and after bracket the call on
// the host clock. Stamps that already fall inside the bracket are kept, so
// adapters that share the host clock (and their pool or queue waits) are left
// alone. Otherwise every stamp is shifted by one delta that puts completion at
// after, which keeps the adapter's measured durations intact.
func rebase(out *adapterv0.Outcome, before, after int64) {
	if out == nil || before <= 0 || after < before {
		return
	}
	d, c := out.GetDispatchedMonoNano(), out.GetCompletedMonoNano()
	if d == 0 && c == 0 {
		return
	}
	if c == 0 {
		c = d
	}
	if d == 0 {
		d = c
	}
	if d >= before && c <= after && d <= c {
		return
	}
	delta := after - c
	shift := func(v int64) int64 {
		if v == 0 {
			return 0
		}
		v += delta
		if v < before {
			v = before
		}
		if v > after {
			v = after
		}
		return v
	}
	out.DispatchedMonoNano = shift(out.GetDispatchedMonoNano())
	out.FirstByteMonoNano = shift(out.GetFirstByteMonoNano())
	out.CompletedMonoNano = shift(out.GetCompletedMonoNano())
}

// stamp fills a missing dispatch/complete bracket from clock and keeps
// completed >= dispatched. Adapters that already set the fields are left
// alone aside from that ordering clamp.
func stamp(out *adapterv0.Outcome, opID uint64, clock port.Clock) *adapterv0.Outcome {
	if out == nil {
		out = &adapterv0.Outcome{OpId: opID, Status: adapterv0.Status_OK}
	}
	if out.OpId == 0 {
		out.OpId = opID
	}
	now := monoNow(clock)
	if out.DispatchedMonoNano == 0 {
		out.DispatchedMonoNano = now
	}
	if out.CompletedMonoNano == 0 {
		out.CompletedMonoNano = monoNow(clock)
	}
	if out.CompletedMonoNano < out.DispatchedMonoNano {
		out.CompletedMonoNano = out.DispatchedMonoNano
	}
	return out
}
