package run

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"strings"
	"sync/atomic"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	pfotel "github.com/dipjyotimetia/pulseforge/internal/engine/otel"
	"github.com/dipjyotimetia/pulseforge/internal/engine/port"
)

// markingPort stamps an idempotency key on each call, injects traceparent,
// and routes unary calls to the gRPC adapter. Other kinds use the HTTP port.
//
// Each call gets its own key: run id, a per-process nonce (so workers of one
// distributed run never collide) and a process-wide sequence. Session op ids
// restart at 1 for every journey, so they cannot be used on their own.
type markingPort struct {
	inner  port.AdapterPort
	grpc   port.AdapterPort
	byKind map[string]port.AdapterPort
	// byAdapter routes ops on plan-declared (sidecar) adapters by the
	// step's adapter id, ahead of any kind. Their payloads are passed as
	// written: no Idempotency-Key header is added.
	byAdapter map[uint32]port.AdapterPort
	runID     string
	nonce     string
	seq       atomic.Uint64
	// obs counts in-flight ops and opens request spans (observe.go).
	obs *observer
}

func newNonce() string {
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "0"
	}
	return hex.EncodeToString(b[:])
}

func (m *markingPort) key() string {
	if m.nonce == "" {
		return m.runID + "-" + itoa(m.seq.Add(1))
	}
	return m.runID + "-" + m.nonce + "-" + itoa(m.seq.Add(1))
}

func (m *markingPort) pick(kind string) port.AdapterPort {
	if m.byKind != nil {
		if p := m.byKind[kind]; p != nil {
			return p
		}
	}
	if kind == "unary" && m.grpc != nil {
		return m.grpc
	}
	return m.inner
}

func (m *markingPort) ports() []port.AdapterPort {
	seen := map[port.AdapterPort]struct{}{}
	var out []port.AdapterPort
	add := func(p port.AdapterPort) {
		if p == nil {
			return
		}
		if _, ok := seen[p]; ok {
			return
		}
		seen[p] = struct{}{}
		out = append(out, p)
	}
	add(m.inner)
	add(m.grpc)
	for _, p := range m.byKind {
		add(p)
	}
	for _, p := range m.byAdapter {
		add(p)
	}
	return out
}

func (m *markingPort) Prepare(ctx context.Context, secrets, config map[string]string) error {
	for _, p := range m.ports() {
		if err := p.Prepare(ctx, secrets, config); err != nil {
			return err
		}
	}
	return nil
}

func (m *markingPort) OpenSession(ctx context.Context, key string, attrs map[string]string) error {
	for _, p := range m.ports() {
		if err := p.OpenSession(ctx, key, attrs); err != nil {
			return err
		}
	}
	return nil
}

func (m *markingPort) CloseSession(ctx context.Context, key string) error {
	var err error
	for _, p := range m.ports() {
		if e := p.CloseSession(ctx, key); err == nil {
			err = e
		}
	}
	return err
}

func (m *markingPort) Execute(ctx context.Context, req port.ExecuteRequest) (*adapterv0.Outcome, error) {
	ctx, done := m.obs.request(ctx, req.Kind)
	req.Trace = pfotel.Inject(req.Trace, ctx)
	p := m.byAdapter[req.AdapterID]
	if p == nil {
		req.Payload = decorate(req.Payload, m.key())
		p = m.pick(req.Kind)
	}
	out, err := p.Execute(ctx, req)
	done(out, err)
	return out, err
}

func (m *markingPort) Stream(ctx context.Context, op planv0.Opcode, req port.ExecuteRequest) (*adapterv0.Outcome, error) {
	ctx, done := m.obs.request(ctx, req.Kind)
	req.Trace = pfotel.Inject(req.Trace, ctx)
	p := m.byAdapter[req.AdapterID]
	if p == nil {
		req.Payload = decorate(req.Payload, m.key())
		p = m.pick(req.Kind)
	}
	out, err := p.Stream(ctx, op, req)
	done(out, err)
	return out, err
}

func (m *markingPort) Teardown(ctx context.Context) error {
	var err error
	for _, p := range m.ports() {
		if e := p.Teardown(ctx); err == nil {
			err = e
		}
	}
	return err
}

func (m *markingPort) Credits() int {
	n := -1
	for _, p := range m.ports() {
		c := p.Credits()
		if n < 0 || c < n {
			n = c
		}
	}
	if n < 0 {
		return 0
	}
	return n
}

func decorate(payload []byte, key string) []byte {
	raw := strings.TrimSpace(string(payload))
	var body map[string]any
	if len(raw) > 0 && raw[0] == '{' {
		dec := json.NewDecoder(bytes.NewReader([]byte(raw)))
		dec.UseNumber() // keep integers above 2^53 exact
		if err := dec.Decode(&body); err != nil {
			return payload
		}
	} else if strings.Contains(raw, "://") {
		body = map[string]any{"url": raw}
	} else {
		return payload
	}
	headers, _ := body["headers"].(map[string]any)
	if headers == nil {
		headers = map[string]any{}
	}
	if _, ok := headers["Idempotency-Key"]; !ok {
		headers["Idempotency-Key"] = key
	}
	body["headers"] = headers
	out, err := json.Marshal(body)
	if err != nil {
		return payload
	}
	return out
}

func itoa(n uint64) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
