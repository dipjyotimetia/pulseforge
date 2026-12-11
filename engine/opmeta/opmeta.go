// Package opmeta carries per-operation metadata between the interpreter, the
// run's adapter wrapper and adapters through the call context, without
// widening the adapter port or the adapter protocol.
//
// The interpreter attaches an *Op to the context of every adapter call. An
// adapter that knows how many bytes it put on and took off the wire reports
// them with AddBytes; adapters that do not are simply counted as zero.
package opmeta

import (
	"context"
	"sync/atomic"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
)

// Op is one adapter operation in flight.
type Op struct {
	// Step is the plan step being executed.
	Step *planv0.Step

	sent atomic.Int64
	recv atomic.Int64
}

type ctxKey struct{}

// With returns ctx carrying op.
func With(ctx context.Context, op *Op) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, ctxKey{}, op)
}

// From returns the operation attached to ctx, or nil.
func From(ctx context.Context) *Op {
	if ctx == nil {
		return nil
	}
	op, _ := ctx.Value(ctxKey{}).(*Op)
	return op
}

// AddBytes adds request and response bytes to the operation in ctx. It is a
// no-op when ctx carries no operation.
func AddBytes(ctx context.Context, sent, recv int64) {
	op := From(ctx)
	if op == nil {
		return
	}
	if sent > 0 {
		op.sent.Add(sent)
	}
	if recv > 0 {
		op.recv.Add(recv)
	}
}

// Bytes reports the bytes sent and received so far. A nil op reports zero.
func (o *Op) Bytes() (sent, recv int64) {
	if o == nil {
		return 0, 0
	}
	return o.sent.Load(), o.recv.Load()
}
