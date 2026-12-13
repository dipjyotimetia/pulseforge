package port

import (
	"context"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
)

// ExecuteRequest is one adapter operation issued by the interpreter.
type ExecuteRequest struct {
	SessionKey string
	OpID       uint64
	Kind       string
	// AdapterID is the step's adapter_id: the index of its capability.
	// Ops on a plan-declared (sidecar) adapter are routed by it.
	AdapterID    uint32
	Payload      []byte
	DeadlineMono int64
	Captures     []*adapterv0.CaptureRule
	Trace        map[string]string
	// Clock is the host monotonic clock. Adapters use it for phase stamps.
	Clock Clock
	// IntendedMono is the scheduler's intended arrival, on Clock.
	IntendedMono int64
}

// AdapterPort is the only gateway from the interpreter to adapters.
type AdapterPort interface {
	Prepare(ctx context.Context, secrets, config map[string]string) error
	OpenSession(ctx context.Context, key string, attrs map[string]string) error
	CloseSession(ctx context.Context, key string) error
	Execute(ctx context.Context, req ExecuteRequest) (*adapterv0.Outcome, error)
	Stream(ctx context.Context, op planv0.Opcode, req ExecuteRequest) (*adapterv0.Outcome, error)
	Teardown(ctx context.Context) error
	// Credits reports the remaining execute window. Zero means the caller
	// must wait for replenishment before sending more work.
	Credits() int
}

// Builtin is an in-process adapter. Implementations must not depend on the
// interpreter or the adapter host.
type Builtin interface {
	Descriptor() *adapterv0.AdapterDescriptor
	Prepare(ctx context.Context, secrets, config map[string]string) error
	OpenSession(ctx context.Context, key string, attrs map[string]string) error
	CloseSession(ctx context.Context, key string) error
	Execute(ctx context.Context, sessionKey string, op *adapterv0.Operation) (*adapterv0.Outcome, error)
	Shutdown(ctx context.Context) error
}
