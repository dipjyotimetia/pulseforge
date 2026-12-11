package grpcadapter

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/internal/tlsconf/tlstest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/reflection"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/descriptorpb"
)

// startHealth serves grpc.health.v1 (a real proto service), optionally with
// server reflection and TLS.
func startHealth(t *testing.T, withReflection bool, opts ...grpc.ServerOption) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer(opts...)
	hs := health.NewServer()
	hs.SetServingStatus("orders", healthpb.HealthCheckResponse_NOT_SERVING)
	healthpb.RegisterHealthServer(gs, hs)
	if withReflection {
		reflection.Register(gs)
	}
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	return lis.Addr().String()
}

func jsonOp(target string, extra map[string]any) *adapterv0.Operation {
	p := map[string]any{"target": target, "method": "/grpc.health.v1.Health/Check", "json": map[string]any{"service": "orders"}}
	for k, v := range extra {
		p[k] = v
	}
	raw, _ := json.Marshal(p)
	return &adapterv0.Operation{Kind: "unary", Payload: raw}
}

func execOK(t *testing.T, a *Adapter, op *adapterv0.Operation) captured {
	t.Helper()
	out, err := a.Execute(context.Background(), "s", op)
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("status %s %s", out.GetStatus(), out.GetErrorMessage())
	}
	return decodeCap(t, out)
}

func wantServingStatus(t *testing.T, c captured) {
	t.Helper()
	var resp struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(c.JSON, &resp); err != nil || resp.Status != "NOT_SERVING" {
		t.Fatalf("json capture %s (%v)", c.JSON, err)
	}
	if c.MessageB64 == "" {
		t.Fatal("raw message_b64 dropped")
	}
}

// Regression (A5): a JSON request is encoded from the schema the server
// publishes by reflection, and the response is JSON in captures.
func TestJSONByServerReflection(t *testing.T) {
	addr := startHealth(t, true)
	a := New()
	if err := a.Prepare(context.Background(), nil, nil); err != nil {
		t.Fatal(err)
	}
	wantServingStatus(t, execOK(t, a, jsonOp(addr, nil)))
	// A JSON string is accepted too, as templates produce strings.
	wantServingStatus(t, execOK(t, a, jsonOp(addr, map[string]any{"json": `{"service":"orders"}`})))
}

// Regression (A5): a protoset describes the method without reflection.
func TestJSONByProtoset(t *testing.T) {
	addr := startHealth(t, false)
	set := &descriptorpb.FileDescriptorSet{File: []*descriptorpb.FileDescriptorProto{
		protodesc.ToFileDescriptorProto(healthpb.File_grpc_health_v1_health_proto),
	}}
	raw, err := proto.Marshal(set)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "health.binpb")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	a := New()
	if err := a.Prepare(context.Background(), nil, map[string]string{"reflection": "false"}); err != nil {
		t.Fatal(err)
	}
	out, _ := a.Execute(context.Background(), "s", jsonOp(addr, nil))
	if out.GetStatus() != adapterv0.Status_REJECTED {
		t.Fatalf("json without schema: %s", out.GetStatus())
	}
	if err := a.Prepare(context.Background(), nil, map[string]string{"protoset": path}); err != nil {
		t.Fatal(err)
	}
	wantServingStatus(t, execOK(t, a, jsonOp(addr, nil)))
	if err := a.Prepare(context.Background(), nil, map[string]string{"protoset": filepath.Join(t.TempDir(), "missing")}); err == nil {
		t.Fatal("missing protoset accepted")
	}
}

// Regression (H8): TLS with a private CA, and mutual TLS.
func TestTLSAndMutualTLS(t *testing.T) {
	pki := tlstest.New(t)
	var sawClientCert atomic.Bool
	addr := startHealth(t, true, grpc.Creds(credentials.NewTLS(pki.ServerConfig(true))),
		grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			if p, ok := peer.FromContext(ctx); ok {
				if ti, ok := p.AuthInfo.(credentials.TLSInfo); ok && len(ti.State.PeerCertificates) > 0 {
					sawClientCert.Store(true)
				}
			}
			return h(ctx, req)
		}))
	a := New()
	if err := a.Prepare(context.Background(), nil, map[string]string{"tls.ca_file": pki.CAFile}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if out, _ := a.Execute(ctx, "s", jsonOp(addr, nil)); out.GetStatus() == adapterv0.Status_OK {
		t.Fatal("mTLS server accepted a client without a certificate")
	}
	if err := a.Prepare(context.Background(), nil, map[string]string{
		"tls.ca_file": pki.CAFile, "tls.cert_file": pki.ClientCert, "tls.key_file": pki.ClientKey,
	}); err != nil {
		t.Fatal(err)
	}
	wantServingStatus(t, execOK(t, a, jsonOp(addr, nil)))
	if !sawClientCert.Load() {
		t.Fatal("server saw no client certificate")
	}
}

// Regression (A1): default_timeout bounds a call whose step set none.
func TestDefaultTimeout(t *testing.T) {
	addr, _ := startEcho(t)
	a := New()
	if err := a.Prepare(context.Background(), nil, map[string]string{"default_timeout": "150ms"}); err != nil {
		t.Fatal(err)
	}
	payload, _ := json.Marshal(map[string]any{"target": addr, "method": "/echo.Echo/Echo", "body": "block"})
	done := make(chan *adapterv0.Outcome, 1)
	go func() {
		out, _ := a.Execute(context.Background(), "s", &adapterv0.Operation{Kind: "unary", Payload: payload})
		done <- out
	}()
	select {
	case out := <-done:
		if out.GetStatus() != adapterv0.Status_TIMEOUT {
			t.Fatalf("status %s", out.GetStatus())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("call without a deadline was not bounded by default_timeout")
	}
}
