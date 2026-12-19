package grpcadapter

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
	"github.com/dipjyotimetia/typhon/internal/netguard"
	"github.com/dipjyotimetia/typhon/pkg/adaptersdk"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
)

func TestDescriptor(t *testing.T) {
	d := New().Descriptor()
	if d.GetName() != "grpc" || d.GetContractVersion() != "0.1.0" || d.GetSessionModel() != "session" {
		t.Fatalf("descriptor %+v", d)
	}
	kinds := d.GetKinds()
	if len(kinds) != 1 {
		t.Fatalf("kinds = %d", len(kinds))
	}
	k := kinds[0]
	if k.GetName() != "unary" || k.GetInteractionShape() != "Call" {
		t.Fatalf("kind %+v", k)
	}
	schema := k.GetJsonSchema()
	if !strings.Contains(schema, `"target"`) || !strings.Contains(schema, `"method"`) || !strings.Contains(schema, `"required"`) {
		t.Fatalf("schema %s", schema)
	}
}

func TestUnaryRoundTripAndTrace(t *testing.T) {
	addr, echo := startEcho(t)
	const secret = "super-secret-token"
	const trace = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	a := New()
	ctx := context.Background()
	// One pooled connection, so the second call reuses the warm one.
	if err := a.Prepare(ctx, map[string]string{"token": secret}, map[string]string{"conns_per_target": "1"}); err != nil {
		t.Fatal(err)
	}
	if err := a.OpenSession(ctx, "s1", nil); err != nil {
		t.Fatal(err)
	}
	if err := a.OpenSession(ctx, "s1", nil); err != nil {
		t.Fatal(err)
	}
	if err := a.CloseSession(ctx, "missing"); err != nil {
		t.Fatal(err)
	}

	payload, err := json.Marshal(map[string]any{
		"target":   addr,
		"method":   "/echo.Echo/Echo",
		"body":     "ping",
		"metadata": map[string]string{"x-test": "1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	out, err := a.Execute(ctx, "s1", &adapterv0.Operation{
		OpId:         7,
		Kind:         "unary",
		Payload:      payload,
		TraceContext: map[string]string{"traceparent": trace},
	})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("status %s (%s)", out.GetStatus(), out.GetErrorMessage())
	}
	if out.GetOpId() != 7 || out.GetNativeCode() != int32(codes.OK) {
		t.Fatalf("op id %d native %d", out.GetOpId(), out.GetNativeCode())
	}
	assertClock(t, out)
	cap := decodeCap(t, out)
	if cap.GRPCCode != "OK" || cap.Body != "ping" {
		t.Fatalf("capture %+v", cap)
	}
	raw, err := base64.StdEncoding.DecodeString(cap.MessageB64)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := field1(raw); !ok || got != "ping" {
		t.Fatalf("message_b64 field1 %q ok=%v", got, ok)
	}
	if strings.Contains(string(out.GetCapturesJson()), secret) || strings.Contains(out.GetErrorMessage(), secret) {
		t.Fatal("secret leaked onto outcome")
	}
	echo.mu.Lock()
	gotTrace := echo.trace
	gotMeta := echo.meta["x-test"]
	echo.mu.Unlock()
	if gotTrace != trace {
		t.Fatalf("traceparent %q", gotTrace)
	}
	if len(gotMeta) != 1 || gotMeta[0] != "1" {
		t.Fatalf("metadata %+v", gotMeta)
	}

	wire := protowire.AppendTag(nil, 1, protowire.BytesType)
	wire = protowire.AppendBytes(wire, []byte("from-b64"))
	payload, err = json.Marshal(map[string]any{
		"target":      addr,
		"method":      "/echo.Echo/Echo",
		"message_b64": base64.StdEncoding.EncodeToString(wire),
	})
	if err != nil {
		t.Fatal(err)
	}
	out, err = a.Execute(ctx, "s1", &adapterv0.Operation{OpId: 8, Kind: "unary", Payload: payload})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("b64 status %s (%s)", out.GetStatus(), out.GetErrorMessage())
	}
	cap = decodeCap(t, out)
	if cap.Body != "from-b64" {
		t.Fatalf("b64 capture %+v", cap)
	}
	if out.GetPhasesNano()["connect"] != 0 {
		t.Fatalf("warm pool connect = %d", out.GetPhasesNano()["connect"])
	}

	if err := a.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := a.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestContextTimeoutAndCancel(t *testing.T) {
	addr, _ := startEcho(t)
	a := New()
	if err := a.Prepare(context.Background(), nil, nil); err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(map[string]any{
		"target": addr,
		"method": "/echo.Echo/Echo",
		"body":   "block",
	})
	if err != nil {
		t.Fatal(err)
	}
	op := &adapterv0.Operation{OpId: 3, Kind: "unary", Payload: payload}

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	out, err := a.Execute(ctx, "s", op)
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_TIMEOUT {
		t.Fatalf("timeout status %s (%s)", out.GetStatus(), out.GetErrorMessage())
	}
	assertClock(t, out)

	ctx, cancel = context.WithCancel(context.Background())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()
	out, err = a.Execute(ctx, "s", op)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_CANCELLED {
		t.Fatalf("cancel status %s (%s)", out.GetStatus(), out.GetErrorMessage())
	}
}

func TestTargetPolicy(t *testing.T) {
	a := New()
	if err := a.Prepare(context.Background(), map[string]string{"token": "sek"}, nil); err != nil {
		t.Fatal(err)
	}
	out, err := a.Execute(context.Background(), "", opTo("10.1.2.3:1", "/echo.Echo/Echo"))
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_REJECTED {
		t.Fatalf("private status %s (%s)", out.GetStatus(), out.GetErrorMessage())
	}
	if out.GetErrorMessage() == "" {
		t.Fatal("missing error_message")
	}
	if len(a.conns) != 0 {
		t.Fatal("rejected target dialed")
	}

	out, err = a.Execute(context.Background(), "", opTo("169.254.169.254:1", "/echo.Echo/Echo"))
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_REJECTED {
		t.Fatalf("metadata status %s (%s)", out.GetStatus(), out.GetErrorMessage())
	}
	if len(a.conns) != 0 {
		t.Fatal("link-local target dialed")
	}

	lab := New()
	if err := lab.Prepare(context.Background(), nil, map[string]string{
		"lab":         "true",
		"allow_hosts": "169.254.169.254",
	}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	out, err = lab.Execute(ctx, "", opTo("169.254.169.254:1", "/echo.Echo/Echo"))
	if err != nil {
		t.Fatal(err)
	}
	switch out.GetStatus() {
	case adapterv0.Status_ERROR, adapterv0.Status_ADAPTER_FAULT, adapterv0.Status_TIMEOUT, adapterv0.Status_CANCELLED:
	default:
		t.Fatalf("lab dial status %s (%s)", out.GetStatus(), out.GetErrorMessage())
	}
	if len(lab.conns) == 0 {
		t.Fatal("lab allowlisted target did not dial")
	}
}

func TestUnknownKind(t *testing.T) {
	a := New()
	out, err := a.Execute(context.Background(), "", &adapterv0.Operation{Kind: "stream", Payload: []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_REJECTED {
		t.Fatalf("status %s", out.GetStatus())
	}
	out, err = a.Execute(context.Background(), "", &adapterv0.Operation{Kind: "unary", Payload: []byte(`{`)})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_REJECTED {
		t.Fatalf("bad json status %s", out.GetStatus())
	}
	out, err = a.Execute(context.Background(), "", &adapterv0.Operation{Kind: "unary", Payload: []byte(`{"target":"127.0.0.1:1"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_REJECTED {
		t.Fatalf("missing method status %s", out.GetStatus())
	}
}

// slowReply is how long the echo server holds a "slow" request.
const slowReply = 40 * time.Millisecond

type echoServer struct {
	mu    sync.Mutex
	trace string
	meta  metadata.MD
}

func (e *echoServer) echo(ctx context.Context, req []byte) (*[]byte, error) {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		e.mu.Lock()
		e.meta = md.Copy()
		if v := md.Get("traceparent"); len(v) > 0 {
			e.trace = v[0]
		}
		e.mu.Unlock()
	}
	body, _ := field1(req)
	if body == "slow" {
		time.Sleep(slowReply)
	}
	if msg, ok := strings.CutPrefix(body, "unavailable:"); ok {
		return nil, status.Error(codes.Unavailable, msg)
	}
	if body == "block" {
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	out := protowire.AppendTag(nil, 1, protowire.BytesType)
	out = protowire.AppendBytes(out, []byte(body))
	return &out, nil
}

func startEcho(t *testing.T) (string, *echoServer) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	impl := &echoServer{}
	gs := grpc.NewServer(grpc.ForceServerCodec(rawCodec{}))
	gs.RegisterService(&grpc.ServiceDesc{
		ServiceName: "echo.Echo",
		Methods: []grpc.MethodDesc{{
			MethodName: "Echo",
			Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				var req []byte
				if err := dec(&req); err != nil {
					return nil, err
				}
				if interceptor != nil {
					return interceptor(ctx, req, &grpc.UnaryServerInfo{Server: srv, FullMethod: "/echo.Echo/Echo"}, func(ctx context.Context, r any) (any, error) {
						return impl.echo(ctx, r.([]byte))
					})
				}
				return impl.echo(ctx, req)
			},
		}},
		Streams:  []grpc.StreamDesc{},
		Metadata: "echo.proto",
	}, nil)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(func() {
		gs.Stop()
	})
	return lis.Addr().String(), impl
}

// An op that never reached a connection reports every phase as 0 and its
// first byte at completion.
func TestFinishWithoutCall(t *testing.T) {
	dispatched := adaptersdk.MonoNano()
	out := finish(&adapterv0.Operation{}, dispatched, adapterv0.Status_REJECTED, codes.OK, nil, "rejected", "x", nil)
	if out.GetFirstByteMonoNano() != out.GetCompletedMonoNano() || out.GetCompletedMonoNano() < dispatched {
		t.Fatalf("dispatched %d first %d completed %d", dispatched, out.GetFirstByteMonoNano(), out.GetCompletedMonoNano())
	}
	if sum := assertPhases(t, out); sum != 0 {
		t.Fatalf("phases %v", out.GetPhasesNano())
	}
}

func opTo(target, method string) *adapterv0.Operation {
	payload, _ := json.Marshal(map[string]string{"target": target, "method": method})
	return &adapterv0.Operation{Kind: "unary", Payload: payload}
}

func decodeCap(t *testing.T, out *adapterv0.Outcome) captured {
	t.Helper()
	var cap captured
	if err := json.Unmarshal(out.GetCapturesJson(), &cap); err != nil {
		t.Fatal(err)
	}
	return cap
}

func assertClock(t *testing.T, out *adapterv0.Outcome) {
	t.Helper()
	if out.GetDispatchedMonoNano() > out.GetFirstByteMonoNano() || out.GetFirstByteMonoNano() > out.GetCompletedMonoNano() {
		t.Fatalf("clock dispatched=%d first=%d completed=%d", out.GetDispatchedMonoNano(), out.GetFirstByteMonoNano(), out.GetCompletedMonoNano())
	}
	assertPhases(t, out)
}

var grpcPhases = []string{"blocked", "connect", "sending", "waiting", "receiving"}

// assertPhases checks the outcome carries exactly the gRPC phases, none
// negative, adding up to no more than the op's duration, and returns their sum.
func assertPhases(t *testing.T, out *adapterv0.Outcome) int64 {
	t.Helper()
	ph := out.GetPhasesNano()
	if len(ph) != len(grpcPhases) {
		t.Fatalf("phases %v, want %v", ph, grpcPhases)
	}
	var sum int64
	for _, k := range grpcPhases {
		v, ok := ph[k]
		if !ok || v < 0 {
			t.Fatalf("phase %s = %d (present %v)", k, v, ok)
		}
		sum += v
	}
	if total := out.GetCompletedMonoNano() - out.GetDispatchedMonoNano(); sum > total {
		t.Fatalf("phases sum %d > op duration %d: %v", sum, total, ph)
	}
	return sum
}

// Ops that set different authorities on one target get their own pooled
// connections, since the authority is fixed when a connection is made.
func TestConnPoolKeysOnAuthority(t *testing.T) {
	a := New()
	defer func() { _ = a.Shutdown(context.Background()) }()
	one, err := a.connFor("127.0.0.1:1", "unary", "a.example", false, policy{conns: 1})
	if err != nil {
		t.Fatal(err)
	}
	again, err := a.connFor("127.0.0.1:1", "unary", "a.example", false, policy{conns: 1})
	if err != nil {
		t.Fatal(err)
	}
	other, err := a.connFor("127.0.0.1:1", "unary", "b.example", false, policy{conns: 1})
	if err != nil {
		t.Fatal(err)
	}
	if one != again {
		t.Fatal("same authority did not reuse the connection")
	}
	if one == other {
		t.Fatal("different authorities shared a connection")
	}
}

// Calls to one target are spread over the pool's connections in turn.
func TestConnPoolRoundRobin(t *testing.T) {
	a := New()
	defer func() { _ = a.Shutdown(context.Background()) }()
	seen := map[*pooledConn]int{}
	for range 8 {
		pc, err := a.connFor("127.0.0.1:1", "plain", "", false, policy{conns: 4})
		if err != nil {
			t.Fatal(err)
		}
		seen[pc]++
	}
	if len(seen) != 4 {
		t.Fatalf("8 calls used %d connections, want 4", len(seen))
	}
	for _, n := range seen {
		if n != 2 {
			t.Fatalf("uneven spread %v", seen)
		}
	}
}

// Regression: the lab flag reads as the HTTP adapter's does (1, t, y, yes,
// true in any case), and allow_hosts entries are normalised the same way
// (port and trailing dot dropped).
func TestLabFlagAndAllowEntries(t *testing.T) {
	for _, lab := range []string{"true", "1", "yes", "T"} {
		a := New()
		if err := a.Prepare(context.Background(), nil, map[string]string{"lab": lab, "allow_hosts": "169.254.1.1:50051"}); err != nil {
			t.Fatal(err)
		}
		if err := a.pol.vet("169.254.1.1"); err != nil {
			t.Errorf("lab=%q: allowlisted link-local target refused: %v", lab, err)
		}
	}
	a := New()
	if err := a.Prepare(context.Background(), nil, map[string]string{"allow_hosts": "API.example.test.:443"}); err != nil {
		t.Fatal(err)
	}
	if err := a.pol.vet("api.example.test"); err != nil {
		t.Errorf("allowlisted host refused: %v", err)
	}
	if err := a.pol.vet("169.254.1.1"); !errors.Is(err, netguard.ErrBlocked) {
		t.Errorf("link-local target = %v, want ErrBlocked", err)
	}
}
