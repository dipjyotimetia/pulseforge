package grpcadapter

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const payloadSchema = `{"type":"object","properties":{"target":{"type":"string"},"method":{"type":"string"},"message_b64":{"type":"string"},"body":{"type":"string"},"json":{},"metadata":{"type":"object","additionalProperties":{"type":"string"}},"tls":{"type":"boolean"},"authority":{"type":"string"}},"required":["target","method"]}`

// Adapter is an in-process gRPC unary client.
type Adapter struct {
	mu       sync.Mutex
	sessions map[string]struct{}
	conns    map[string]*connSet
	pol      policy
	shut     bool
}

// connSet is a pool of client connections to one target. Calls take them in
// turn, so load spreads over several HTTP/2 connections: one connection is
// capped by the server's MaxConcurrentStreams and, behind an L4 load
// balancer, would pin every call to one backend.
type connSet struct {
	conns []*pooledConn
	next  atomic.Uint64
}

func (c *connSet) pick() *pooledConn {
	return c.conns[int(c.next.Add(1)-1)%len(c.conns)]
}

// defaultConnsPerTarget is the pool size when Prepare sets none.
const defaultConnsPerTarget = 4

type policy struct {
	allow netguard.Allowlist
	lab   bool
	tls   bool
	conns int
	// tlsSet is the tls block: CA, client certificate, server name.
	tlsSet *tlsconf.Set
	// timeout bounds a call whose op carries no deadline of its own.
	timeout time.Duration
	// protoset describes methods for JSON requests; reflection, when on,
	// asks the server for methods the protoset does not have.
	protoset   *schema
	reflection bool
	// reflect caches schemas fetched by reflection. Prepare installs a
	// fresh one; ops use the one in their policy snapshot.
	reflect *reflectionCache
}

// defaultCallTimeout bounds calls from steps that set no timeout, so a
// black-holed target cannot hold a user until the hard end.
const defaultCallTimeout = 60 * time.Second

type pooledConn struct {
	conn *grpc.ClientConn
	// obs times the connection's transport and its calls' phases.
	obs *grpcobs.Handler
	// dial records whether the connection's latest dial ran the
	// generator out of file descriptors or local ports.
	dial sysres.DialWatch
}

type requestPayload struct {
	Target     string            `json:"target"`
	Method     string            `json:"method"`
	MessageB64 string            `json:"message_b64"`
	Body       string            `json:"body"`
	Metadata   map[string]string `json:"metadata"`
	TLS        *bool             `json:"tls"`
	Authority  string            `json:"authority"`
	// JSON is the request as protobuf JSON: an object, or a string that
	// holds one. The method's schema comes from the protoset or from
	// server reflection.
	JSON json.RawMessage `json:"json"`
}

type captured struct {
	GRPCCode   string `json:"grpc_code"`
	Body       string `json:"body"`
	MessageB64 string `json:"message_b64"`
	// JSON is the response as protobuf JSON when the method's schema is
	// known, so captures can use /json/<field>.
	JSON json.RawMessage `json:"json,omitempty"`
}

// rawCodec sends and receives raw protobuf bytes while advertising the proto
// content subtype. It is not registered globally.
type rawCodec struct{}

func (rawCodec) Name() string { return "proto" }

func (rawCodec) Marshal(v any) ([]byte, error) {
	switch m := v.(type) {
	case *[]byte:
		if m == nil {
			return nil, nil
		}
		return append([]byte(nil), (*m)...), nil
	case []byte:
		return append([]byte(nil), m...), nil
	default:
		return nil, errors.New("grpcadapter: codec expects *[]byte")
	}
}

func (rawCodec) Unmarshal(data []byte, v any) error {
	dst, ok := v.(*[]byte)
	if !ok || dst == nil {
		return errors.New("grpcadapter: codec expects *[]byte")
	}
	if data == nil {
		*dst = nil
		return nil
	}
	*dst = append([]byte(nil), data...)
	return nil
}

// New returns a gRPC unary adapter. Prepare may run before Execute.
func New() *Adapter {
	return &Adapter{
		sessions: map[string]struct{}{},
		conns:    map[string]*connSet{},
		pol:      policy{allow: netguard.Allowlist{}},
	}
}

// Descriptor publishes the unary Call kind and payload schema.
func (a *Adapter) Descriptor() *adapterv0.AdapterDescriptor {
	return &adapterv0.AdapterDescriptor{
		Name:            "grpc",
		ContractVersion: contracts.Version,
		SessionModel:    "session",
		Kinds: []*adapterv0.OperationKind{{
			Name:             "unary",
			InteractionShape: "Call",
			JsonSchema:       payloadSchema,
		}},
	}
}

// Prepare applies the host allowlist, lab mode, and the default TLS flag.
// secrets are accepted for the adapter contract and are not stored or logged.
func (a *Adapter) Prepare(_ context.Context, secrets, config map[string]string) error {
	_ = secrets
	if config == nil {
		config = map[string]string{}
	}
	allow := netguard.ParseAllowlist(config["allow_hosts"])
	a.mu.Lock()
	conns := defaultConnsPerTarget
	if raw := strings.TrimSpace(config["conns_per_target"]); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 1024 {
			a.mu.Unlock()
			return errors.New("conns_per_target: want 1..1024")
		}
		conns = n
	}
	a.mu.Unlock()
	tlsSet, err := tlsconf.Parse(config)
	if err != nil {
		return err
	}
	// A tls block implies TLS unless tls: false says otherwise.
	useTLS, err := tlsconf.Enabled(config, "tls", tlsSet.Configured)
	if err != nil {
		return err
	}
	timeout := defaultCallTimeout
	if raw := strings.TrimSpace(config["default_timeout"]); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d < 0 {
			return errors.New("default_timeout: invalid")
		}
		timeout = d
	}
	reflection, err := tlsconf.Enabled(config, "reflection", true)
	if err != nil {
		return err
	}
	var ps *schema
	if raw := strings.TrimSpace(config["protoset"]); raw != "" {
		var paths []string
		for p := range strings.SplitSeq(raw, ",") {
			if p = strings.TrimSpace(p); p != "" {
				paths = append(paths, p)
			}
		}
		if ps, err = loadProtosets(paths); err != nil {
			return err
		}
	}
	a.mu.Lock()
	a.pol = policy{
		allow:      allow,
		lab:        netguard.Lab(config),
		tls:        useTLS,
		conns:      conns,
		tlsSet:     tlsSet,
		timeout:    timeout,
		protoset:   ps,
		reflection: reflection,
		reflect:    &reflectionCache{},
	}
	// Connections carry the TLS settings they were made with.
	old := a.conns
	a.conns = map[string]*connSet{}
	a.mu.Unlock()
	for _, set := range old {
		for _, pc := range set.conns {
			_ = pc.conn.Close()
		}
	}
	return nil
}

// OpenSession records a session key. Opening the same key again is a no-op.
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

// Execute performs one unary RPC.
func (a *Adapter) Execute(ctx context.Context, sessionKey string, op *adapterv0.Operation) (*adapterv0.Outcome, error) {
	_ = sessionKey
	if op == nil {
		op = &adapterv0.Operation{}
	}
	dispatched := adaptersdk.MonoNano()
	if op.GetKind() != "unary" {
		return finish(op, dispatched, adapterv0.Status_REJECTED, 0, nil, "rejected", "unknown kind "+op.GetKind(), nil), nil
	}
	var payload requestPayload
	if err := json.Unmarshal(op.GetPayload(), &payload); err != nil {
		return finish(op, dispatched, adapterv0.Status_REJECTED, 0, nil, "rejected", "invalid payload", nil), nil
	}
	payload.Target = strings.TrimSpace(payload.Target)
	payload.Method = strings.TrimSpace(payload.Method)
	if payload.Target == "" || payload.Method == "" {
		return finish(op, dispatched, adapterv0.Status_REJECTED, 0, nil, "rejected", "target and method are required", nil), nil
	}
	host, err := hostOf(payload.Target)
	if err != nil {
		return finish(op, dispatched, adapterv0.Status_REJECTED, 0, nil, "rejected", "invalid target", nil), nil
	}
	pol := a.policy()
	if err := pol.vet(host); err != nil {
		return finish(op, dispatched, adapterv0.Status_REJECTED, 0, nil, "rejected", err.Error(), nil), nil
	}
	if _, has := ctx.Deadline(); !has && pol.timeout > 0 {
		// Only when the step set no timeout (and the engine no default),
		// so a deadline is never wrapped twice.
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, pol.timeout)
		defer cancel()
	}

	useTLS := pol.tls
	if payload.TLS != nil {
		useTLS = *payload.TLS
	}
	mode := "plain"
	if useTLS {
		mode = "tls"
	}
	pc, err := a.connFor(payload.Target, mode, strings.TrimSpace(payload.Authority), useTLS, pol)
	if err != nil {
		return failOutcome(ctx, op, dispatched, err, nil, nil, false), nil
	}
	// The op needs the connection from here (reflection may dial it).
	call := &grpcobs.Call{}
	call.Begin(pc.obs, pc.conn.GetState() == connectivity.Ready)

	var (
		raw   []byte
		sch   *schema
		mdesc protoreflect.MethodDescriptor
	)
	if len(payload.JSON) > 0 && string(payload.JSON) != "null" {
		sch, mdesc, err = a.describe(ctx, pc, payload.Target+"|"+mode, payload.Method, pol)
		if err != nil {
			if ctx.Err() != nil {
				return failOutcome(ctx, op, dispatched, ctx.Err(), nil, call, false), nil
			}
			return finish(op, dispatched, adapterv0.Status_REJECTED, 0, nil, "rejected", err.Error(), call), nil
		}
		raw, err = sch.encodeJSON(mdesc, jsonBody(payload.JSON))
	} else {
		raw, err = encodeRequest(payload)
	}
	if err != nil {
		return finish(op, dispatched, adapterv0.Status_REJECTED, 0, nil, "rejected", err.Error(), call), nil
	}

	md := metadata.New(payload.Metadata)
	if tc := op.GetTraceContext(); tc != nil {
		if tp := tc["traceparent"]; tp != "" {
			md.Set("traceparent", tp)
		}
	}
	callCtx := grpcobs.WithCall(metadata.NewOutgoingContext(ctx, md), call)

	var resp []byte
	invokeErr := pc.conn.Invoke(callCtx, payload.Method, &raw, &resp, grpc.ForceCodec(rawCodec{}))
	sent, recv := call.Bytes()
	opmeta.AddBytes(ctx, sent, recv)
	out := failOutcome(ctx, op, dispatched, invokeErr, &resp, call, pc.dial.Faulted())
	if mdesc != nil && invokeErr == nil {
		out.CapturesJson = captureWith(codes.OK, resp, sch.decodeJSON(mdesc, resp))
	}
	return out, nil
}

// describe finds the schema of method: in the protoset, else by server
// reflection on the call's own connection.
func (a *Adapter) describe(ctx context.Context, pc *pooledConn, connKey, method string, pol policy) (*schema, protoreflect.MethodDescriptor, error) {
	var perr error
	if pol.protoset != nil {
		md, err := pol.protoset.method(method)
		if err == nil {
			return pol.protoset, md, nil
		}
		perr = err
	}
	if !pol.reflection {
		if perr == nil {
			perr = errors.New("json request needs a protoset or server reflection")
		}
		return nil, nil, perr
	}
	svc, _, err := splitMethod(method)
	if err != nil {
		return nil, nil, err
	}
	if pol.reflect == nil {
		return nil, nil, errors.New("json request needs Prepare before server reflection")
	}
	sch, err := pol.reflect.get(ctx, connKey+"|"+svc, pc.conn, svc)
	if err != nil {
		return nil, nil, err
	}
	md, err := sch.method(method)
	if err != nil {
		return nil, nil, err
	}
	return sch, md, nil
}

// jsonBody accepts the request as a JSON object or as a string holding one,
// since templated plans usually carry it as a string.
func jsonBody(raw json.RawMessage) []byte {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return []byte(s)
	}
	return raw
}

// Shutdown closes pooled connections. A second call is a no-op.
func (a *Adapter) Shutdown(context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.shut {
		return nil
	}
	a.shut = true
	for _, set := range a.conns {
		for _, pc := range set.conns {
			if pc != nil && pc.conn != nil {
				_ = pc.conn.Close()
			}
		}
	}
	a.conns = map[string]*connSet{}
	return nil
}

func (a *Adapter) policy() policy {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.pol
}

func (a *Adapter) connFor(target, mode, authority string, useTLS bool, pol policy) (*pooledConn, error) {
	// The authority is fixed when a connection is made, so ops that set
	// different authorities (virtual hosts) need their own connections.
	key := target + "|" + mode + "|" + authority
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.shut {
		return nil, errors.New("adapter shut down")
	}
	if a.conns == nil {
		a.conns = map[string]*connSet{}
	}
	if set, ok := a.conns[key]; ok {
		return set.pick(), nil
	}
	n := pol.conns
	if n < 1 {
		n = defaultConnsPerTarget
	}
	set := &connSet{}
	for i := 0; i < n; i++ {
		pc, err := newConn(target, authority, useTLS, pol)
		if err != nil {
			for _, c := range set.conns {
				_ = c.conn.Close()
			}
			return nil, err
		}
		set.conns = append(set.conns, pc)
	}
	a.conns[key] = set
	return set.pick(), nil
}

// labDial is gRPC's own dial for lab mode: TCP, or a Unix socket for the
// "unix:" addresses gRPC passes a custom dialer (abstract ones start with a
// NUL byte).
func labDial(ctx context.Context, addr string) (net.Conn, error) {
	var d net.Dialer
	switch {
	case strings.HasPrefix(addr, "unix:"):
		return d.DialContext(ctx, "unix", strings.TrimPrefix(addr, "unix:"))
	case strings.HasPrefix(addr, "\x00"):
		return d.DialContext(ctx, "unix", "@"+addr[1:])
	}
	return d.DialContext(ctx, "tcp", addr)
}

func newConn(target, authority string, useTLS bool, pol policy) (*pooledConn, error) {
	lab := pol.lab
	var creds credentials.TransportCredentials
	if useTLS {
		host, _ := hostOf(target)
		cfg := pol.tlsSet.For(host)
		if cfg.ServerName == "" && authority != "" {
			if h, _, err := net.SplitHostPort(authority); err == nil {
				cfg.ServerName = h
			} else {
				cfg.ServerName = authority
			}
		}
		creds = credentials.NewTLS(cfg)
	} else {
		creds = insecure.NewCredentials()
	}
	pc := &pooledConn{obs: &grpcobs.Handler{}}
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		grpc.WithStatsHandler(pc.obs),
	}
	// Every dial goes through pc.dial, so a call that fails because the
	// generator ran out of descriptors or ports is told apart from a
	// server that answered Unavailable.
	dial := labDial
	if !lab {
		// Vet what the target resolves to at dial time, not only its
		// name, so an allowlisted name cannot resolve (or rebind) to a
		// metadata or link-local address.
		guard := &netguard.Dialer{}
		dial = func(ctx context.Context, addr string) (net.Conn, error) {
			return guard.DialContext(ctx, "tcp", addr)
		}
	}
	opts = append(opts, grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
		c, err := dial(ctx, addr)
		pc.dial.Observe(err)
		return c, err
	}))
	if authority != "" {
		opts = append(opts, grpc.WithAuthority(authority))
	}
	gc, err := grpc.NewClient(target, opts...)
	if err != nil {
		return nil, err
	}
	pc.conn = gc
	return pc, nil
}

// vet applies the allowlist to a target host; its addresses are vetted
// again at dial time unless the run is in lab mode.
func (p policy) vet(host string) error {
	return p.allow.VetHost(host, p.lab)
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

func encodeRequest(p requestPayload) ([]byte, error) {
	if p.MessageB64 != "" {
		raw, err := base64.StdEncoding.DecodeString(p.MessageB64)
		if err != nil {
			return nil, errors.New("invalid message_b64")
		}
		return raw, nil
	}
	out := protowire.AppendTag(nil, 1, protowire.BytesType)
	out = protowire.AppendBytes(out, []byte(p.Body))
	return out, nil
}

func field1String(b []byte) string {
	s, ok := field1(b)
	if !ok {
		return ""
	}
	return s
}

func field1(b []byte) (string, bool) {
	rest := b
	for len(rest) > 0 {
		num, typ, n := protowire.ConsumeTag(rest)
		if n < 0 {
			return "", false
		}
		rest = rest[n:]
		if typ == protowire.BytesType {
			v, m := protowire.ConsumeBytes(rest)
			if m < 0 {
				return "", false
			}
			if num == 1 {
				return string(v), true
			}
			rest = rest[m:]
			continue
		}
		m := protowire.ConsumeFieldValue(num, typ, rest)
		if m < 0 {
			return "", false
		}
		rest = rest[m:]
	}
	return "", false
}

// dialFault is whether the connection's latest dial ran the generator
// out of file descriptors or local ports (see classify).
func failOutcome(ctx context.Context, op *adapterv0.Operation, dispatched int64, err error, resp *[]byte, call *grpcobs.Call, dialFault bool) *adapterv0.Outcome {
	st, code, class, msg := classify(ctx, err, dialFault)
	var cap []byte
	if resp != nil || err == nil || st != adapterv0.Status_REJECTED {
		var raw []byte
		if resp != nil {
			raw = *resp
		}
		cap = capture(code, raw)
	}
	return finish(op, dispatched, st, code, cap, class, msg, call)
}

// classify maps err to an outcome. It is a generator fault (the
// generator's limit, not the target's) only on errno evidence from this
// process: err itself carries EMFILE/ENFILE/EADDRNOTAVAIL/EADDRINUSE from a
// local dial or socket call, or the call failed Unavailable while the
// connection's own dialer had just failed that way (dialFault). gRPC turns
// a failed dial into an Unavailable status that keeps only the dial
// error's text, and a server can send any text in its status, so the
// status message is never read for this.
func classify(ctx context.Context, err error, dialFault bool) (adapterv0.Status, codes.Code, string, string) {
	if err == nil {
		return adapterv0.Status_OK, codes.OK, "", ""
	}
	if s, isStatus := status.FromError(err); isStatus {
		if dialFault && s.Code() == codes.Unavailable {
			return adapterv0.Status_GENERATOR_FAULT, codes.Unavailable, "generator_fault", err.Error()
		}
	} else if sysres.IsResourceExhausted(err) {
		return adapterv0.Status_GENERATOR_FAULT, codes.Unavailable, "generator_fault", err.Error()
	}
	st, ok := status.FromError(err)
	code := codes.Unknown
	msg := err.Error()
	if ok {
		code = st.Code()
		if st.Message() != "" {
			msg = st.Message()
		}
	}
	switch code {
	case codes.DeadlineExceeded:
		return adapterv0.Status_TIMEOUT, code, "timeout", msg
	case codes.Canceled:
		return adapterv0.Status_CANCELLED, code, "cancelled", msg
	case codes.Unavailable:
		// The server (or its proxy) is overloaded or down: the target's
		// failure, not the adapter's.
		return adapterv0.Status_ERROR, code, "unavailable", msg
	case codes.ResourceExhausted:
		return adapterv0.Status_ERROR, code, "resource_exhausted", msg
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return adapterv0.Status_TIMEOUT, codes.DeadlineExceeded, "timeout", msg
	}
	if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
		return adapterv0.Status_CANCELLED, codes.Canceled, "cancelled", msg
	}
	if code == codes.OK {
		code = codes.Unknown
	}
	return adapterv0.Status_ERROR, code, "error", msg
}

func capture(code codes.Code, raw []byte) []byte {
	return captureWith(code, raw, nil)
}

func captureWith(code codes.Code, raw []byte, js json.RawMessage) []byte {
	body := ""
	if len(raw) > 0 {
		body = field1String(raw)
	}
	blob, err := json.Marshal(captured{
		GRPCCode:   code.String(),
		Body:       body,
		MessageB64: base64.StdEncoding.EncodeToString(raw),
		JSON:       js,
	})
	if err != nil {
		return []byte(`{"grpc_code":"","body":"","message_b64":""}`)
	}
	return blob
}

// finish builds an outcome. call, when the op got as far as needing a
// connection, supplies the phases and the first response time; otherwise
// every phase is 0.
func finish(op *adapterv0.Operation, dispatched int64, st adapterv0.Status, code codes.Code, cap []byte, class, msg string, call *grpcobs.Call) *adapterv0.Outcome {
	completed := max(adaptersdk.MonoNano(), dispatched)
	first := completed
	var phases map[string]int64
	if call != nil {
		phases = call.Phases(completed, adaptersdk.MonoAt)
		if r := call.FirstResponse(adaptersdk.MonoAt); r > 0 {
			first = min(max(r, dispatched), completed)
		}
	} else {
		phases = (&grpcobs.Call{}).Phases(completed, adaptersdk.MonoAt)
	}
	if st == adapterv0.Status_OK {
		class = ""
		msg = ""
	}
	return &adapterv0.Outcome{
		OpId:               op.GetOpId(),
		Status:             st,
		NativeCode:         int32(code),
		CapturesJson:       cap,
		DispatchedMonoNano: dispatched,
		FirstByteMonoNano:  first,
		CompletedMonoNano:  completed,
		PhasesNano:         phases,
		ErrorClass:         class,
		ErrorMessage:       msg,
	}
}

var _ port.Builtin = (*Adapter)(nil)
