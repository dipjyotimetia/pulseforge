package grpcstream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/engine/port"
	"github.com/dipjyotimetia/pulseforge/internal/netguard"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const (
	contractVersion = "0.1.0"
	payloadSchema   = `{"type":"object","properties":{"target":{"type":"string"},"method":{"type":"string"},"messages":{"type":"array","items":{"type":"string"}}},"required":["target"]}`
)

var monoOrigin = time.Now()

func mono() int64 {
	d := time.Since(monoOrigin)
	if d < 0 {
		return 0
	}
	return d.Nanoseconds()
}

// Adapter is an in-process gRPC bidi client.
type Adapter struct {
	mu       sync.Mutex
	allow    map[string]struct{}
	conns    map[string]*grpc.ClientConn
	sessions map[string]struct{}
	shut     bool
}

type requestPayload struct {
	Target   string   `json:"target"`
	Method   string   `json:"method"`
	Messages []string `json:"messages"`
}

type captured struct {
	Frames []string `json:"frames"`
}

// New returns a gRPC streaming adapter.
func New() *Adapter {
	return &Adapter{
		allow:    map[string]struct{}{},
		conns:    map[string]*grpc.ClientConn{},
		sessions: map[string]struct{}{},
	}
}

// Descriptor publishes the bidi Stream kind.
func (a *Adapter) Descriptor() *adapterv0.AdapterDescriptor {
	return &adapterv0.AdapterDescriptor{
		Name:            "grpcstream",
		ContractVersion: contractVersion,
		SessionModel:    "session",
		Kinds: []*adapterv0.OperationKind{{
			Name:             "bidi",
			InteractionShape: "Stream",
			JsonSchema:       payloadSchema,
		}},
	}
}

// Prepare installs the host allowlist. Loopback targets stay allowed when the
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

// Execute opens one bidi stream and exchanges each message for one frame.
func (a *Adapter) Execute(ctx context.Context, sessionKey string, op *adapterv0.Operation) (*adapterv0.Outcome, error) {
	_ = sessionKey
	if op == nil {
		op = &adapterv0.Operation{}
	}
	dispatched := mono()
	if a.closed() {
		return finish(op, dispatched, adapterv0.Status_ERROR, nil, "error", "adapter shut down"), nil
	}
	if op.GetKind() != "bidi" {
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
	payload.Target = strings.TrimSpace(payload.Target)
	payload.Method = strings.TrimSpace(payload.Method)
	if payload.Target == "" {
		return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", "target is required"), nil
	}
	if payload.Method == "" {
		payload.Method = defaultMethod
	}
	host, err := hostOf(payload.Target)
	if err != nil {
		return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", "invalid target"), nil
	}
	if err := a.vet(host); err != nil {
		return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", err.Error()), nil
	}
	conn, err := a.connFor(payload.Target)
	if err != nil {
		st, class, msg := classify(ctx, err)
		return finish(op, dispatched, st, nil, class, msg), nil
	}
	frames, err := exchange(ctx, conn, payload.Method, payload.Messages)
	if err != nil {
		st, class, msg := classify(ctx, err)
		return finish(op, dispatched, st, nil, class, msg), nil
	}
	if frames == nil {
		frames = []string{}
	}
	return finish(op, dispatched, adapterv0.Status_OK, mustJSON(captured{Frames: frames}), "", ""), nil
}

// Shutdown closes pooled connections. A second call is a no-op.
func (a *Adapter) Shutdown(context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.shut {
		return nil
	}
	a.shut = true
	for _, c := range a.conns {
		if c != nil {
			_ = c.Close()
		}
	}
	a.conns = map[string]*grpc.ClientConn{}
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

func (a *Adapter) connFor(target string) (*grpc.ClientConn, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.shut {
		return nil, errors.New("adapter shut down")
	}
	if a.conns == nil {
		a.conns = map[string]*grpc.ClientConn{}
	}
	if c, ok := a.conns[target]; ok {
		return c, nil
	}
	guard := &netguard.Dialer{}
	c, err := grpc.NewClient(target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		// Vet what the target resolves to, not just its name.
		grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
			return guard.DialContext(ctx, "tcp", addr)
		}),
		grpc.WithDefaultCallOptions(grpc.CallContentSubtype(codecName)),
	)
	if err != nil {
		return nil, err
	}
	a.conns[target] = c
	return c, nil
}

// exchange sends each message and reads one reply to it, then half-closes
// and reads to the end of the stream, so a status the server sends after its
// last reply (a failure in its trailers) is not lost. Replies past one per
// message are read and dropped.
func exchange(ctx context.Context, conn *grpc.ClientConn, method string, messages []string) ([]string, error) {
	// Cancelling on return releases the stream on every early exit.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	desc := &grpc.StreamDesc{
		StreamName:    "Talk",
		ServerStreams: true,
		ClientStreams: true,
	}
	stream, err := conn.NewStream(ctx, desc, method, grpc.CallContentSubtype(codecName))
	if err != nil {
		return nil, err
	}
	frames := make([]string, 0, len(messages))
	for _, m := range messages {
		b := []byte(m)
		if err := stream.SendMsg(&b); err != nil {
			if errors.Is(err, io.EOF) {
				// The stream ended under us; RecvMsg reports why.
				return nil, finalStatus(stream)
			}
			return nil, err
		}
		var resp []byte
		if err := stream.RecvMsg(&resp); err != nil {
			if errors.Is(err, io.EOF) {
				return nil, fmt.Errorf("stream ended after %d of %d replies", len(frames), len(messages))
			}
			return nil, err
		}
		frames = append(frames, string(resp))
	}
	if err := stream.CloseSend(); err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if err := finalStatus(stream); err != nil {
		return nil, err
	}
	return frames, nil
}

// finalStatus reads a stream to its end and returns its status: nil for OK.
func finalStatus(stream grpc.ClientStream) error {
	for {
		var extra []byte
		err := stream.RecvMsg(&extra)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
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

func hostOf(target string) (string, error) {
	host, _, err := net.SplitHostPort(target)
	if err != nil {
		return "", err
	}
	host = canonicalHost(host)
	if host == "" {
		return "", errors.New("invalid target")
	}
	return host, nil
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
	if st, ok := status.FromError(err); ok {
		switch st.Code() {
		case codes.DeadlineExceeded:
			return adapterv0.Status_TIMEOUT, "timeout", messageOf(st, err)
		case codes.Canceled:
			return adapterv0.Status_CANCELLED, "cancelled", messageOf(st, err)
		}
		if st.Message() != "" {
			return adapterv0.Status_ERROR, "error", st.Message()
		}
	}
	return adapterv0.Status_ERROR, "error", err.Error()
}

func messageOf(st *status.Status, err error) string {
	if st != nil && st.Message() != "" {
		return st.Message()
	}
	return err.Error()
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
