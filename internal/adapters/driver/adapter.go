package driver

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/opmeta"
	"github.com/dipjyotimetia/pulseforge/internal/engine/port"
)

const (
	contractVersion = "0.1.0"
	payloadSchema   = `{"type":"object","properties":{"name":{"type":"string"},"input":{"type":"string"}},"required":["name"]}`
)

var monoOrigin = time.Now()

func mono() int64 {
	d := time.Since(monoOrigin)
	if d < 0 {
		return 0
	}
	return d.Nanoseconds()
}

// Handler runs one named step under the execute context.
type Handler func(ctx context.Context, name, input string) (string, error)

// Adapter invokes a Handler for kind step.
type Adapter struct {
	mu       sync.Mutex
	h        Handler
	sessions map[string]struct{}
	shut     bool
}

type requestPayload struct {
	Name  string `json:"name"`
	Input string `json:"input"`
}

type captured struct {
	Output string `json:"output"`
}

// New returns a driver adapter. A nil handler fails Prepare.
func New(h Handler) *Adapter {
	return &Adapter{
		h:        h,
		sessions: map[string]struct{}{},
	}
}

// Descriptor publishes the reserved step kind.
func (a *Adapter) Descriptor() *adapterv0.AdapterDescriptor {
	return &adapterv0.AdapterDescriptor{
		Name:            "driver",
		ContractVersion: contractVersion,
		SessionModel:    "session",
		Kinds: []*adapterv0.OperationKind{{
			Name:             "step",
			InteractionShape: "Call",
			JsonSchema:       payloadSchema,
		}},
	}
}

// Prepare fails when the handler is nil.
func (a *Adapter) Prepare(context.Context, map[string]string, map[string]string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.h == nil {
		return errors.New("driver: nil handler")
	}
	return nil
}

// OpenSession records a session key.
func (a *Adapter) OpenSession(_ context.Context, key string, _ map[string]string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.sessions == nil {
		a.sessions = map[string]struct{}{}
	}
	a.sessions[key] = struct{}{}
	return nil
}

// CloseSession drops a session key. An unknown key is not an error.
func (a *Adapter) CloseSession(_ context.Context, key string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.sessions, key)
	return nil
}

// Execute runs the handler for kind step. The handler sees ctx.
func (a *Adapter) Execute(ctx context.Context, sessionKey string, op *adapterv0.Operation) (*adapterv0.Outcome, error) {
	_ = sessionKey
	if op == nil {
		op = &adapterv0.Operation{}
	}
	dispatched := mono()
	if a.closed() {
		return finish(op, dispatched, adapterv0.Status_ERROR, nil, "error", "adapter shut down"), nil
	}
	if op.GetKind() != "step" {
		return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", "unknown kind "+op.GetKind()), nil
	}
	h := a.handler()
	if h == nil {
		return finish(op, dispatched, adapterv0.Status_ERROR, nil, "error", "nil handler"), nil
	}
	var payload requestPayload
	if len(op.GetPayload()) == 0 {
		return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", "invalid payload"), nil
	}
	if err := json.Unmarshal(op.GetPayload(), &payload); err != nil {
		return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", "invalid payload"), nil
	}
	payload.Name = strings.TrimSpace(payload.Name)
	if payload.Name == "" {
		return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", "name is required"), nil
	}
	if err := ctx.Err(); err != nil {
		st, class, msg := classify(ctx, err)
		return finish(op, dispatched, st, nil, class, msg), nil
	}
	output, err := h(ctx, payload.Name, payload.Input)
	if err != nil {
		st, class, msg := classify(ctx, err)
		return finish(op, dispatched, st, nil, class, msg), nil
	}
	reportBytes(ctx, payload.Input, output)
	return finish(op, dispatched, adapterv0.Status_OK, mustJSON(captured{Output: output}), "", ""), nil
}

// reportBytes reports the step's input as sent and its output as received,
// unless the handler reported bytes itself (it sees ctx, and so opmeta).
// A driver step has no phases: the handler is opaque.
func reportBytes(ctx context.Context, input, output string) {
	if sent, recv := opmeta.From(ctx).Bytes(); sent != 0 || recv != 0 {
		return
	}
	opmeta.AddBytes(ctx, int64(len(input)), int64(len(output)))
}

// Shutdown is idempotent.
func (a *Adapter) Shutdown(context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.shut = true
	return nil
}

func (a *Adapter) handler() Handler {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.h
}

func (a *Adapter) closed() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.shut
}

func classify(ctx context.Context, err error) (adapterv0.Status, string, string) {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return adapterv0.Status_TIMEOUT, "timeout", err.Error()
	}
	if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
		return adapterv0.Status_CANCELLED, "cancelled", err.Error()
	}
	return adapterv0.Status_ERROR, "error", err.Error()
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil || len(b) == 0 || b[0] != '{' {
		return []byte(`{}`)
	}
	return b
}

func finish(op *adapterv0.Operation, dispatched int64, st adapterv0.Status, cap []byte, class, msg string) *adapterv0.Outcome {
	if cap == nil {
		cap = []byte(`{}`)
	}
	done := max(mono(), dispatched)
	if st == adapterv0.Status_OK {
		class = ""
		msg = ""
	}
	return &adapterv0.Outcome{
		OpId:               op.GetOpId(),
		Status:             st,
		CapturesJson:       cap,
		DispatchedMonoNano: dispatched,
		FirstByteMonoNano:  done,
		CompletedMonoNano:  done,
		ErrorClass:         class,
		ErrorMessage:       msg,
	}
}

var _ port.Builtin = (*Adapter)(nil)
