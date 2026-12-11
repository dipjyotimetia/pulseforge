package ws

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/engine/port"
	"github.com/dipjyotimetia/pulseforge/internal/netguard"
)

const (
	contractVersion = "0.1.0"
	payloadSchema   = `{"type":"object","properties":{"url":{"type":"string"},"message":{"type":"string"}},"required":["url"]}`
)

var monoOrigin = time.Now()

func mono() int64 {
	d := time.Since(monoOrigin)
	if d < 0 {
		return 0
	}
	return d.Nanoseconds()
}

// Adapter dials one WebSocket, writes one text frame, and reads one frame.
type Adapter struct {
	mu       sync.Mutex
	allow    map[string]struct{}
	conns    map[*websocket.Conn]struct{}
	sessions map[string]struct{}
	shut     bool
	// dial vets the addresses a host resolves to, so an allowlisted name
	// cannot lead to a metadata or other link-local address.
	dial *http.Client
}

type requestPayload struct {
	URL     string `json:"url"`
	Message string `json:"message"`
}

type captured struct {
	Body string `json:"body"`
}

// New returns a WebSocket adapter.
func New() *Adapter {
	return &Adapter{
		allow:    map[string]struct{}{},
		conns:    map[*websocket.Conn]struct{}{},
		sessions: map[string]struct{}{},
		dial: &http.Client{Transport: &http.Transport{
			DialContext:       (&netguard.Dialer{}).DialContext,
			ForceAttemptHTTP2: false,
		}},
	}
}

// Descriptor publishes the websocket Call kind.
func (a *Adapter) Descriptor() *adapterv0.AdapterDescriptor {
	return &adapterv0.AdapterDescriptor{
		Name:            "websocket",
		ContractVersion: contractVersion,
		SessionModel:    "session",
		Kinds: []*adapterv0.OperationKind{{
			Name:             "websocket",
			InteractionShape: "Call",
			JsonSchema:       payloadSchema,
		}},
	}
}

// Prepare installs the host allowlist. Loopback URLs stay allowed when the
// list is empty. secrets are accepted and not stored.
func (a *Adapter) Prepare(_ context.Context, secrets, config map[string]string) error {
	_ = secrets
	if config == nil {
		config = map[string]string{}
	}
	allow := map[string]struct{}{}
	for _, part := range strings.Split(config["allow_hosts"], ",") {
		host := normAllow(part)
		if host != "" {
			allow[host] = struct{}{}
		}
	}
	a.mu.Lock()
	a.allow = allow
	a.mu.Unlock()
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

// Execute dials url, writes message as text, and returns the next frame in
// captures_json field body.
func (a *Adapter) Execute(ctx context.Context, sessionKey string, op *adapterv0.Operation) (*adapterv0.Outcome, error) {
	_ = sessionKey
	if op == nil {
		op = &adapterv0.Operation{}
	}
	dispatched := mono()
	if a.closed() {
		return finish(op, dispatched, adapterv0.Status_ERROR, nil, "error", "adapter shut down"), nil
	}
	if op.GetKind() != "websocket" {
		return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", "unknown kind "+op.GetKind()), nil
	}
	if err := ctx.Err(); err != nil {
		st, class, msg := classify(ctx, err)
		return finish(op, dispatched, st, nil, class, msg), nil
	}
	var payload requestPayload
	if err := json.Unmarshal(op.GetPayload(), &payload); err != nil {
		return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", "invalid payload"), nil
	}
	payload.URL = strings.TrimSpace(payload.URL)
	host, err := hostOfURL(payload.URL)
	if err != nil {
		return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", err.Error()), nil
	}
	if err := a.vet(host); err != nil {
		return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", err.Error()), nil
	}
	conn, _, err := websocket.Dial(ctx, payload.URL, &websocket.DialOptions{HTTPClient: a.dial})
	if err != nil {
		st, class, msg := classify(ctx, err)
		return finish(op, dispatched, st, nil, class, msg), nil
	}
	if !a.track(conn) {
		_ = conn.Close(websocket.StatusGoingAway, "shutdown")
		return finish(op, dispatched, adapterv0.Status_ERROR, nil, "error", "adapter shut down"), nil
	}
	defer a.release(conn)

	if err := conn.Write(ctx, websocket.MessageText, []byte(payload.Message)); err != nil {
		st, class, msg := classify(ctx, err)
		return finish(op, dispatched, st, nil, class, msg), nil
	}
	_, data, err := conn.Read(ctx)
	if err != nil {
		st, class, msg := classify(ctx, err)
		return finish(op, dispatched, st, nil, class, msg), nil
	}
	return finish(op, dispatched, adapterv0.Status_OK, mustJSON(captured{Body: string(data)}), "", ""), nil
}

// Shutdown closes open websocket dials. A second call is a no-op.
func (a *Adapter) Shutdown(context.Context) error {
	a.mu.Lock()
	if a.shut {
		a.mu.Unlock()
		return nil
	}
	a.shut = true
	open := a.conns
	a.conns = map[*websocket.Conn]struct{}{}
	a.mu.Unlock()
	// The close handshake can take seconds per connection; doing it under
	// the lock would stall every Execute meanwhile.
	for c := range open {
		_ = c.Close(websocket.StatusGoingAway, "shutdown")
	}
	return nil
}

func (a *Adapter) closed() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.shut
}

func (a *Adapter) vet(host string) error {
	a.mu.Lock()
	allow := a.allow
	a.mu.Unlock()
	return vetHost(host, allow)
}

func (a *Adapter) track(c *websocket.Conn) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.shut {
		return false
	}
	if a.conns == nil {
		a.conns = map[*websocket.Conn]struct{}{}
	}
	a.conns[c] = struct{}{}
	return true
}

func (a *Adapter) release(c *websocket.Conn) {
	a.mu.Lock()
	delete(a.conns, c)
	a.mu.Unlock()
	_ = c.Close(websocket.StatusNormalClosure, "")
}

func vetHost(host string, allow map[string]struct{}) error {
	if host == "localhost" {
		return nil
	}
	if ip := net.ParseIP(host); ip != nil {
		if ip.IsLoopback() {
			return nil
		}
		if ip.IsLinkLocalUnicast() {
			return errors.New("link-local address blocked")
		}
	}
	if _, ok := allow[host]; !ok {
		return errors.New("host not allowlisted")
	}
	return nil
}

func hostOfURL(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return "", errors.New("invalid url")
	}
	switch strings.ToLower(u.Scheme) {
	case "ws", "wss", "http", "https":
	default:
		return "", errors.New("unsupported scheme")
	}
	host := canonicalHost(u.Hostname())
	if host == "" {
		return "", errors.New("invalid url")
	}
	return host, nil
}

func normAllow(part string) string {
	part = strings.TrimSpace(part)
	if part == "" {
		return ""
	}
	if host, _, err := net.SplitHostPort(part); err == nil {
		part = host
	}
	return canonicalHost(part)
}

func canonicalHost(host string) string {
	host = strings.TrimSpace(host)
	host = strings.Trim(host, "[]")
	host = strings.TrimSuffix(host, ".")
	if ip := net.ParseIP(host); ip != nil {
		return ip.String()
	}
	return strings.ToLower(host)
}

func classify(ctx context.Context, err error) (adapterv0.Status, string, string) {
	if err == nil {
		return adapterv0.Status_OK, "", ""
	}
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
	done := mono()
	if done < dispatched {
		done = dispatched
	}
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
