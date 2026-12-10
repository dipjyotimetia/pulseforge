package run

import (
	"context"
	"encoding/json"
	"strings"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/engine/port"
)

// markingPort stamps an idempotency key on each call and accepts a raw URL
// payload from the compiler by wrapping it as JSON for the HTTP adapter.
type markingPort struct {
	inner port.AdapterPort
	runID string
}

func (m *markingPort) Prepare(ctx context.Context, secrets, config map[string]string) error {
	return m.inner.Prepare(ctx, secrets, config)
}

func (m *markingPort) OpenSession(ctx context.Context, key string, attrs map[string]string) error {
	return m.inner.OpenSession(ctx, key, attrs)
}

func (m *markingPort) CloseSession(ctx context.Context, key string) error {
	return m.inner.CloseSession(ctx, key)
}

func (m *markingPort) Execute(ctx context.Context, req port.ExecuteRequest) (*adapterv0.Outcome, error) {
	req.Payload = decorate(req.Payload, m.runID, req.OpID)
	return m.inner.Execute(ctx, req)
}

func (m *markingPort) Stream(ctx context.Context, op planv0.Opcode, req port.ExecuteRequest) (*adapterv0.Outcome, error) {
	req.Payload = decorate(req.Payload, m.runID, req.OpID)
	return m.inner.Stream(ctx, op, req)
}

func (m *markingPort) Teardown(ctx context.Context) error { return m.inner.Teardown(ctx) }

func (m *markingPort) Credits() int { return m.inner.Credits() }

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
