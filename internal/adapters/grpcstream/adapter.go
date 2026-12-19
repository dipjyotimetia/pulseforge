package grpcstream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/dipjyotimetia/typhon/contracts"
	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
	"github.com/dipjyotimetia/typhon/internal/adapters/grpcobs"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
	"github.com/dipjyotimetia/typhon/internal/netguard"
	"github.com/dipjyotimetia/typhon/internal/sysres"
	"github.com/dipjyotimetia/typhon/internal/tlsconf"
	"github.com/dipjyotimetia/typhon/pkg/adaptersdk"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	payloadSchema = `{"type":"object","properties":{"target":{"type":"string"},"method":{"type":"string"},"messages":{"type":"array","items":{"type":"string"}},"mode":{"enum":["bidi","server","client"]},"metadata":{"type":"object","additionalProperties":{"type":"string"}},"tls":{"type":"boolean"},"authority":{"type":"string"}},"required":["target"]}`

	// defaultStreamTimeout bounds a stream whose step set no timeout.
	defaultStreamTimeout = 60 * time.Second
	// maxFrames bounds the replies kept for captures; later ones are
	// read and counted but not kept.
	maxFrames = 10000
)

// Adapter is an in-process gRPC bidi client.
type Adapter struct {
	mu       sync.Mutex
	allow    netguard.Allowlist
	conns    map[string]*streamConn
	sessions map[string]struct{}
	shut     bool
	tls      bool
	tlsSet   *tlsconf.Set
	timeout  time.Duration
	// connsPer is how many connections each target gets (conns_per_target);
	// sessions are spread over them by a hash of their key.
	connsPer int
}

// defaultConnsPerTarget is how many connections a target gets unless
// conns_per_target says otherwise, as for unary gRPC: every stream on one
// HTTP/2 connection shared one TCP flow, one server connection's
// concurrent-stream limit, and one backend behind a connection-level
// load balancer.
const defaultConnsPerTarget = 4

type requestPayload struct {
	Target   string   `json:"target"`
	Method   string   `json:"method"`
	Messages []string `json:"messages"`
	// Mode is bidi (default: one reply per message), server (send the
	// first message, then read replies until the server ends the stream)
	// or client (send every message, then read the one reply).
	Mode      string            `json:"mode"`
	Metadata  map[string]string `json:"metadata"`
	TLS       *bool             `json:"tls"`
	Authority string            `json:"authority"`
}

type captured struct {
	Frames []string `json:"frames"`
	// Count is the number of replies read, including any past maxFrames.
	Count    int    `json:"count"`
	GRPCCode string `json:"grpc_code"`
}

// New returns a gRPC streaming adapter.
func New() *Adapter {
	return &Adapter{
		allow:    netguard.Allowlist{},
		conns:    map[string]*streamConn{},
		sessions: map[string]struct{}{},
	}
}

// Descriptor publishes the bidi Stream kind.
func (a *Adapter) Descriptor() *adapterv0.AdapterDescriptor {
	return &adapterv0.AdapterDescriptor{
		Name:            "grpcstream",
		ContractVersion: contracts.Version,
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
	allow := netguard.ParseAllowlist(config["allow_hosts"])
	tlsSet, err := tlsconf.Parse(config)
	if err != nil {
		return err
	}
	useTLS, err := tlsconf.Enabled(config, "tls", tlsSet.Configured)
	if err != nil {
		return err
	}
	timeout := defaultStreamTimeout
	if raw := strings.TrimSpace(config["default_timeout"]); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < 0 {
			return errors.New("default_timeout: invalid")
		}
		timeout = d
	}
	connsPer := defaultConnsPerTarget
	if raw := strings.TrimSpace(config["conns_per_target"]); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 1024 {
			return errors.New("conns_per_target: want 1..1024")
		}
		connsPer = n
	}
	a.mu.Lock()
	a.connsPer = connsPer
	a.allow = allow
	a.tls = useTLS
	a.tlsSet = tlsSet
	a.timeout = timeout
	// Connections carry the TLS settings they were made with.
	old := a.conns
	a.conns = map[string]*streamConn{}
	a.mu.Unlock()
	for _, c := range old {
		_ = c.Close()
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

// Execute opens one bidi stream and exchanges each message for one frame.
func (a *Adapter) Execute(ctx context.Context, sessionKey string, op *adapterv0.Operation) (*adapterv0.Outcome, error) {
	if op == nil {
		op = &adapterv0.Operation{}
	}
	dispatched := adaptersdk.MonoNano()
	if a.closed() {
		return finish(op, dispatched, adapterv0.Status_ERROR, nil, "error", "adapter shut down"), nil
	}
	if op.GetKind() != "bidi" {
		return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", "unknown kind "+op.GetKind()), nil
	}
	if err := ctx.Err(); err != nil {
		return failed(ctx, op, dispatched, err, false), nil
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
	switch payload.Mode {
	case "", "bidi", "server", "client":
	default:
		return finish(op, dispatched, adapterv0.Status_REJECTED, nil, "rejected", "mode must be bidi, server or client"), nil
	}
	a.mu.Lock()
	useTLS, timeout := a.tls, a.timeout
	a.mu.Unlock()
	if payload.TLS != nil {
		useTLS = *payload.TLS
	}
	if _, has := ctx.Deadline(); !has && timeout > 0 {
		// Only when the step set no timeout, so a deadline is never
		// wrapped twice.
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	conn, err := a.connFor(sessionKey, payload.Target, useTLS, strings.TrimSpace(payload.Authority))
	if err != nil {
		return failed(ctx, op, dispatched, err, false), nil
	}
	md := metadata.New(payload.Metadata)
	if tp := op.GetTraceContext()["traceparent"]; tp != "" {
		md.Set("traceparent", tp)
	}
	call := &grpcobs.Call{}
	call.Begin(conn.obs, conn.GetState() == connectivity.Ready)
	callCtx := grpcobs.WithCall(metadata.NewOutgoingContext(ctx, md), call)
	res, err := exchange(callCtx, conn.ClientConn, payload.Method, payload.Mode, payload.Messages)
	sent, recv := call.Bytes()
	opmeta.AddBytes(ctx, sent, recv)
	var out *adapterv0.Outcome
	if err != nil {
		out = failed(ctx, op, dispatched, err, conn.dial.Faulted())
	} else {
		if res.frames == nil {
			res.frames = []string{}
		}
		out = finish(op, dispatched, adapterv0.Status_OK, mustJSON(captured{Frames: res.frames, Count: res.count, GRPCCode: codes.OK.String()}), "", "")
	}
	if res.first > 0 {
		out.FirstByteMonoNano = res.first
	}
	out.PhasesNano = call.Phases(out.CompletedMonoNano, adaptersdk.MonoAt)
	return out, nil
}

// failed is the outcome of a stream that ended in err, with the gRPC
// status code as the native code and in captures. dialFault is whether
// the connection's latest dial ran the generator out of descriptors or
// ports (see classify).
func failed(ctx context.Context, op *adapterv0.Operation, dispatched int64, err error, dialFault bool) *adapterv0.Outcome {
	st, class, msg := classify(ctx, err, dialFault)
	code := status.Code(err)
	if code == codes.Unknown {
		switch st {
		case adapterv0.Status_TIMEOUT:
			code = codes.DeadlineExceeded
		case adapterv0.Status_CANCELLED:
			code = codes.Canceled
		}
	}
	out := finish(op, dispatched, st, mustJSON(captured{Frames: []string{}, GRPCCode: code.String()}), class, msg)
	out.NativeCode = int32(code)
	return out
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
	a.conns = map[string]*streamConn{}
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
	// Addresses a name resolves to are vetted again when it is dialled.
	// This adapter has no lab mode.
	return allow.VetHost(host, false)
}

// streamConn is a pooled connection and the stats handler that times it.
type streamConn struct {
	*grpc.ClientConn
	obs *grpcobs.Handler
	// dial records whether the latest dial ran the generator out of file
	// descriptors or local ports.
	dial *sysres.DialWatch
}

// connFor is session's connection to target: one of connsPer, by a hash of
// the session key (a session without a key uses the first).
func (a *Adapter) connFor(session, target string, useTLS bool, authority string) (*streamConn, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.shut {
		return nil, errors.New("adapter shut down")
	}
	if a.conns == nil {
		a.conns = map[string]*streamConn{}
	}
	var slot uint64
	if session != "" {
		h := uint64(14695981039346656037)
		for i := 0; i < len(session); i++ {
			h ^= uint64(session[i])
			h *= 1099511628211
		}
		slot = h % uint64(max(a.connsPer, 1))
	}
	key := target + "|" + strconv.FormatBool(useTLS) + "|" + authority + "|" + strconv.FormatUint(slot, 10)
	if c, ok := a.conns[key]; ok {
		return c, nil
	}
	creds := insecure.NewCredentials()
	if useTLS {
		host, _ := hostOf(target)
		cfg := a.tlsSet.For(host)
		if cfg.ServerName == "" && authority != "" {
			if h, _, err := net.SplitHostPort(authority); err == nil {
				cfg.ServerName = h
			} else {
				cfg.ServerName = authority
			}
		}
		creds = credentials.NewTLS(cfg)
	}
	guard := &netguard.Dialer{}
	obs := &grpcobs.Handler{}
	watch := &sysres.DialWatch{}
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		grpc.WithStatsHandler(obs),
		// Vet what the target resolves to, not just its name. Every dial
		// is watched so running out of descriptors or ports is told
		// apart from a server that answered Unavailable.
		grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
			c, err := guard.DialContext(ctx, "tcp", addr)
			watch.Observe(err)
			return c, err
		}),
		grpc.WithDefaultCallOptions(grpc.CallContentSubtype(codecName)),
	}
	if authority != "" {
		opts = append(opts, grpc.WithAuthority(authority))
	}
	gc, err := grpc.NewClient(target, opts...)
	if err != nil {
		return nil, err
	}
	c := &streamConn{ClientConn: gc, obs: obs, dial: watch}
	a.conns[key] = c
	return c, nil
}

type exchangeResult struct {
	frames []string
	count  int
	// first is when the first reply arrived (mono), 0 if none did.
	first int64
}

func (r *exchangeResult) add(b []byte) {
	if r.count == 0 {
		r.first = adaptersdk.MonoNano()
	}
	r.count++
	if len(r.frames) < maxFrames {
		r.frames = append(r.frames, string(b))
	}
}

// exchange runs one stream. In bidi mode it sends each message and reads
// one reply to it; in client mode it sends every message first. Either way
// it then half-closes and reads to the end of the stream, so a status the
// server sends after its last reply (a failure in its trailers) is not
// lost. Server mode sends the first message, half-closes, and keeps every
// reply until the server ends the stream.
func exchange(ctx context.Context, conn *grpc.ClientConn, method, mode string, messages []string) (exchangeResult, error) {
	var res exchangeResult
	// Cancelling on return releases the stream on every early exit.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	desc := &grpc.StreamDesc{
		StreamName:    "Talk",
		ServerStreams: true,
		ClientStreams: mode != "server",
	}
	stream, err := conn.NewStream(ctx, desc, method, grpc.CallContentSubtype(codecName))
	if err != nil {
		return res, err
	}
	send := func(m string) error {
		b := []byte(m)
		if err := stream.SendMsg(&b); err != nil {
			if errors.Is(err, io.EOF) {
				// The stream ended under us; RecvMsg reports why.
				if ferr := readToEnd(stream, nil); ferr != nil {
					return ferr
				}
				return errors.New("stream ended before every message was sent")
			}
			return err
		}
		return nil
	}
	switch mode {
	case "server":
		first := ""
		if len(messages) > 0 {
			first = messages[0]
		}
		if err := send(first); err != nil {
			return res, err
		}
	case "client":
		for _, m := range messages {
			if err := send(m); err != nil {
				return res, err
			}
		}
	default:
		res.frames = make([]string, 0, len(messages))
		for _, m := range messages {
			if err := send(m); err != nil {
				return res, err
			}
			var resp []byte
			if err := stream.RecvMsg(&resp); err != nil {
				if errors.Is(err, io.EOF) {
					return res, fmt.Errorf("stream ended after %d of %d replies", res.count, len(messages))
				}
				return res, err
			}
			res.add(resp)
		}
	}
	if err := stream.CloseSend(); err != nil && !errors.Is(err, io.EOF) {
		return res, err
	}
	keep := &res
	if mode == "" || mode == "bidi" {
		// Replies past one per message are read and dropped.
		keep = nil
	}
	if err := readToEnd(stream, keep); err != nil {
		return res, err
	}
	return res, nil
}

// readToEnd reads a stream to its end, keeping replies in res when it is
// not nil, and returns its status: nil for OK.
func readToEnd(stream grpc.ClientStream, res *exchangeResult) error {
	for {
		var msg []byte
		err := stream.RecvMsg(&msg)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if res != nil {
			res.add(msg)
		}
	}
}

func hostOf(target string) (string, error) {
	host, _, err := net.SplitHostPort(target)
	if err != nil {
		return "", err
	}
	host = netguard.Host(host)
	if host == "" {
		return "", errors.New("invalid target")
	}
	return host, nil
}

// classify maps err to an outcome. It is a generator fault only on errno
// evidence from this process: err carries EMFILE/ENFILE/EADDRNOTAVAIL/
// EADDRINUSE from a local dial or socket call, or the stream failed
// Unavailable while the connection's own dialer had just failed that way
// (dialFault). A status's text is never read for this: the server can send
// any text.
func classify(ctx context.Context, err error, dialFault bool) (adapterv0.Status, string, string) {
	if err == nil {
		return adapterv0.Status_OK, "", ""
	}
	if s, isStatus := status.FromError(err); isStatus {
		if dialFault && s.Code() == codes.Unavailable {
			return adapterv0.Status_GENERATOR_FAULT, "generator_fault", err.Error()
		}
	} else if sysres.IsResourceExhausted(err) {
		return adapterv0.Status_GENERATOR_FAULT, "generator_fault", err.Error()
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
		// Ops that opened a stream replace these with measured phases.
		PhasesNano:   (&grpcobs.Call{}).Phases(done, adaptersdk.MonoAt),
		ErrorClass:   class,
		ErrorMessage: msg,
	}
}

var _ port.Builtin = (*Adapter)(nil)
