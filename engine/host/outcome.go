package host

import (
	"context"
	"errors"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/engine/port"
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

// applyDeadline extends a Unix-nano operation deadline by the configured grace.
// Explicit cancellation of ctx is unchanged.
func applyDeadline(ctx context.Context, deadlineMono int64, grace time.Duration) (context.Context, context.CancelFunc) {
	if deadlineMono < unixDeadlineFloor {
		return ctx, func() {}
	}
	return context.WithDeadline(ctx, time.Unix(0, deadlineMono).Add(grace))
}

func outcomeFromCtx(ctx context.Context, req port.ExecuteRequest) *adapterv0.Outcome {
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
	now := time.Now().UnixNano()
	return &adapterv0.Outcome{
		OpId:               req.OpID,
		Status:             st,
		ErrorClass:         class,
		ErrorMessage:       msg,
		DispatchedMonoNano: now,
		CompletedMonoNano:  now,
	}
}

func faultOutcome(req port.ExecuteRequest, msg string) *adapterv0.Outcome {
	now := time.Now().UnixNano()
	return &adapterv0.Outcome{
		OpId:               req.OpID,
		Status:             adapterv0.Status_ADAPTER_FAULT,
		ErrorClass:         "adapter_fault",
		ErrorMessage:       msg,
		DispatchedMonoNano: now,
		CompletedMonoNano:  now,
	}
}

// stamp fills a missing dispatch/complete bracket with wall-clock nanos and
// keeps completed >= dispatched. Adapters that already set the fields are
// left alone aside from that ordering clamp.
func stamp(out *adapterv0.Outcome, opID uint64) *adapterv0.Outcome {
	if out == nil {
		out = &adapterv0.Outcome{OpId: opID, Status: adapterv0.Status_OK}
	}
	if out.OpId == 0 {
		out.OpId = opID
	}
	now := time.Now().UnixNano()
	if out.DispatchedMonoNano == 0 {
		out.DispatchedMonoNano = now
	}
	if out.CompletedMonoNano == 0 {
		out.CompletedMonoNano = time.Now().UnixNano()
	}
	if out.CompletedMonoNano < out.DispatchedMonoNano {
		out.CompletedMonoNano = out.DispatchedMonoNano
	}
	return out
}
