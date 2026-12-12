package pubsub

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http/httptrace"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/dipjyotimetia/pulseforge/contracts"
	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/internal/adapters/httpobs"
	"github.com/dipjyotimetia/pulseforge/internal/engine/opmeta"
	"github.com/dipjyotimetia/pulseforge/internal/engine/port"
	"github.com/dipjyotimetia/pulseforge/pkg/adaptersdk"
)

const payloadSchema = `{"type":"object","properties":{"topic":{"type":"string"},"body":{"type":"string"},"group":{"type":"string"}},"required":["topic"]}`

// Backend is where messages go: the in-memory Broker, or Google Cloud
// Pub/Sub through GCPBackend.
type Backend interface {
	Publish(ctx context.Context, topic, body string) error
	// Pull returns the next message for group (a subscription) on topic, or
	// ok false when none is waiting.
	Pull(ctx context.Context, topic, group string) (body string, ok bool, err error)
}

// Adapter publishes and pulls against a Backend (an in-memory Broker by
// default).
type Adapter struct {
	mu       sync.Mutex
	broker   Backend
	sessions map[string]struct{}
	shut     bool
}

type requestPayload struct {
	Topic string `json:"topic"`
	Body  string `json:"body"`
	Group string `json:"group"`
}

type captured struct {
	Body string `json:"body"`
	// BodyEncoding is "base64" when the message data is not UTF-8 text
	// and Body holds it base64-encoded (as the http adapter's captures).
	BodyEncoding string `json:"body_encoding,omitempty"`
}

// capturedBody captures body as is when it is UTF-8, otherwise base64 with
// encoding "base64", since JSON would replace every invalid byte and
// corrupt binary message data.
func capturedBody(body string) captured {
	if utf8.ValidString(body) {
		return captured{Body: body}
	}
	return captured{Body: base64.StdEncoding.EncodeToString([]byte(body)), BodyEncoding: "base64"}
}

// New returns a pubsub adapter with a process-local broker.
func New() *Adapter {
	return &Adapter{
		broker:   NewBroker(),
		sessions: map[string]struct{}{},
	}
}

// SetBroker replaces the adapter broker. A nil broker installs a fresh one.
// Tests use this to share a board with the adapter.
func (a *Adapter) SetBroker(b *Broker) {
	if b == nil {
		b = NewBroker()
	}
	a.SetBackend(b)
}

// SetBackend replaces where messages go.
func (a *Adapter) SetBackend(b Backend) {
	if b == nil {
		b = NewBroker()
	}
	a.mu.Lock()
	a.broker = b
	a.mu.Unlock()
}

// Descriptor publishes the publish and pull Call kinds.
func (a *Adapter) Descriptor() *adapterv0.AdapterDescriptor {
	return &adapterv0.AdapterDescriptor{
		Name:            "pubsub",
		ContractVersion: contracts.Version,
		SessionModel:    "session",
		Kinds: []*adapterv0.OperationKind{
			{Name: "publish", InteractionShape: "Call", JsonSchema: payloadSchema},
			{Name: "pull", InteractionShape: "Call", JsonSchema: payloadSchema},
		},
	}
}

// Prepare accepts the adapter contract. The broker is installed in-process
// with SetBroker, not through config.
func (a *Adapter) Prepare(context.Context, map[string]string, map[string]string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.broker == nil {
		a.broker = NewBroker()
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

// Execute publishes or pulls one message. An empty topic is REJECTED.
func (a *Adapter) Execute(ctx context.Context, sessionKey string, op *adapterv0.Operation) (*adapterv0.Outcome, error) {
	_ = sessionKey
	if op == nil {
		op = &adapterv0.Operation{}
	}
	dispatched := adaptersdk.MonoNano()
	if err := ctx.Err(); err != nil {
		st, class, msg := classify(ctx, err)
		return finish(op, dispatched, st, nil, class, msg), nil
	}
	if a.closed() {
		return finish(op, dispatched, adapterv0.Status_ERROR, nil, "error", "adapter shut down"), nil
	}
	kind := op.GetKind()
	if kind != "publish" && kind != "pull" {
		return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", "unknown kind "+kind), nil
	}
	var payload requestPayload
	if len(op.GetPayload()) == 0 {
		return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", "invalid payload"), nil
	}
	if err := json.Unmarshal(op.GetPayload(), &payload); err != nil {
		return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", "invalid payload"), nil
	}
	payload.Topic = strings.TrimSpace(payload.Topic)
	if payload.Topic == "" {
		return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", "topic is required"), nil
	}
	b := a.current()
	if b == nil {
		return finish(op, dispatched, adapterv0.Status_ERROR, nil, "error", "broker is not configured"), nil
	}
	switch kind {
	case "publish":
		ph, err := timed(ctx, b, func(ctx context.Context) error { return b.Publish(ctx, payload.Topic, payload.Body) })
		if err != nil {
			st, class, msg := classify(ctx, err)
			return withPhases(finish(op, dispatched, st, nil, class, msg), ph), nil
		}
		opmeta.AddBytes(ctx, int64(len(payload.Body)), 0)
		return withPhases(finish(op, dispatched, adapterv0.Status_OK, mustJSON(capturedBody(payload.Body)), "", ""), ph), nil
	default:
		var (
			body string
			ok   bool
		)
		ph, err := timed(ctx, b, func(ctx context.Context) (err error) {
			body, ok, err = b.Pull(ctx, payload.Topic, payload.Group)
			return err
		})
		if err != nil {
			st, class, msg := classify(ctx, err)
			return withPhases(finish(op, dispatched, st, nil, class, msg), ph), nil
		}
		if !ok {
			// Nothing was there to consume. Reporting OK with an empty body
			// would count it as a delivered message and overstate throughput.
			return withPhases(finish(op, dispatched, adapterv0.Status_ERROR, nil, "empty", "no message available"), ph), nil
		}
		opmeta.AddBytes(ctx, 0, int64(len(body)))
		return withPhases(finish(op, dispatched, adapterv0.Status_OK, mustJSON(capturedBody(body)), "", ""), ph), nil
	}
}

// phWaiting is the canonical phase (engine/opmeta.Phases) a backend without
// HTTP reports: the call until the broker answered.
const phWaiting = "waiting"

// timed runs call against b. A GCPBackend's HTTP requests (pull and its
// acknowledge, a token refresh) are traced as the http adapter traces a
// request, their phases summed: blocked, dns, connect, tls, sending,
// waiting, receiving. Any other backend answers in one opaque call, timed as
// waiting.
func timed(ctx context.Context, b Backend, call func(context.Context) error) (func(done int64) map[string]int64, error) {
	if _, isHTTP := b.(*GCPBackend); isHTTP {
		tr := httpobs.New(adaptersdk.MonoNano)
		err := call(httptrace.WithClientTrace(ctx, tr.ClientTrace()))
		end := adaptersdk.MonoNano()
		return func(done int64) map[string]int64 { return tr.Phases(min(end, done)) }, err
	}
	start := adaptersdk.MonoNano()
	err := call(ctx)
	end := adaptersdk.MonoNano()
	return func(done int64) map[string]int64 {
		return map[string]int64{phWaiting: max(min(end, done)-start, 0)}
	}, err
}

func withPhases(out *adapterv0.Outcome, phases func(done int64) map[string]int64) *adapterv0.Outcome {
	out.PhasesNano = phases(out.CompletedMonoNano)
	return out
}

// Shutdown is idempotent.
func (a *Adapter) Shutdown(context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.shut = true
	return nil
}

func (a *Adapter) current() Backend {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.broker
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
	done := max(adaptersdk.MonoNano(), dispatched)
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
