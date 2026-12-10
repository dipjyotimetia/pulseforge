package run

import (
	"context"
	"encoding/json"
	"strings"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	pfotel "github.com/dipjyotimetia/pulseforge/engine/otel"
	"github.com/dipjyotimetia/pulseforge/engine/port"
)

// markingPort stamps an idempotency key on each call, injects traceparent,
// and routes unary calls to the gRPC adapter. Other kinds use the HTTP port.
type markingPort struct {
	inner port.AdapterPort
	grpc  port.AdapterPort
	runID string
}

func (m *markingPort) pick(kind string) port.AdapterPort {
	if kind == "unary" && m.grpc != nil {
		return m.grpc
	}
	return m.inner
}

func (m *markingPort) Prepare(ctx context.Context, secrets, config map[string]string) error {
	if err := m.inner.Prepare(ctx, secrets, config); err != nil {
		return err
	}
	if m.grpc != nil {
		return m.grpc.Prepare(ctx, secrets, config)
	}
	return nil
}

func (m *markingPort) OpenSession(ctx context.Context, key string, attrs map[string]string) error {
	if err := m.inner.OpenSession(ctx, key, attrs); err != nil {
		return err
	}
	if m.grpc != nil {
		return m.grpc.OpenSession(ctx, key, attrs)
	}
	return nil
}

func (m *markingPort) CloseSession(ctx context.Context, key string) error {
	if err := m.inner.CloseSession(ctx, key); err != nil {
		return err
	}
	if m.grpc != nil {
		return m.grpc.CloseSession(ctx, key)
	}
	return nil
}

func (m *markingPort) Execute(ctx context.Context, req port.ExecuteRequest) (*adapterv0.Outcome, error) {
	req.Trace = pfotel.Inject(req.Trace, ctx)
	req.Payload = decorate(req.Payload, m.runID, req.OpID)
	return m.pick(req.Kind).Execute(ctx, req)
}

func (m *markingPort) Stream(ctx context.Context, op planv0.Opcode, req port.ExecuteRequest) (*adapterv0.Outcome, error) {
	req.Trace = pfotel.Inject(req.Trace, ctx)
	req.Payload = decorate(req.Payload, m.runID, req.OpID)
	return m.pick(req.Kind).Stream(ctx, op, req)
}

func (m *markingPort) Teardown(ctx context.Context) error {
	err := m.inner.Teardown(ctx)
	if m.grpc != nil {
		if gerr := m.grpc.Teardown(ctx); err == nil {
			err = gerr
		}
	}
	return err
}

func (m *markingPort) Credits() int {
	n := m.inner.Credits()
	if m.grpc == nil {
		return n
	}
	if g := m.grpc.Credits(); g < n {
		return g
	}
	return n
}

func decorate(payload []byte, runID string, opID uint64) []byte {
	key := runID + "-" + itoa(opID)
	raw := strings.TrimSpace(string(payload))
	var body map[string]any
	if len(raw) > 0 && raw[0] == '{' {
		if err := json.Unmarshal([]byte(raw), &body); err != nil {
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
