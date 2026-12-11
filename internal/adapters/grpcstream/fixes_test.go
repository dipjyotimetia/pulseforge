package grpcstream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/internal/tlsconf/tlstest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// startServerStream serves Talk as a server stream: for the one request it
// sends n replies, then ends OK. It records the request metadata.
func startServerStream(t *testing.T, n int, sawMeta *atomic.Value, opts ...grpc.ServerOption) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	desc := EchoServiceDesc
	desc.Streams = []grpc.StreamDesc{{
		StreamName: "Talk", ServerStreams: true, ClientStreams: true,
		Handler: func(_ any, stream grpc.ServerStream) error {
			if md, ok := metadata.FromIncomingContext(stream.Context()); ok && sawMeta != nil {
				sawMeta.Store(md.Get("x-tenant"))
			}
			var req []byte
			if err := stream.RecvMsg(&req); err != nil {
				return err
			}
			if string(req) == "block" {
				<-stream.Context().Done()
				return stream.Context().Err()
			}
			for i := 0; i < n; i++ {
				b := []byte(fmt.Sprintf("%s-%d", req, i))
				if err := stream.SendMsg(&b); err != nil {
					return err
				}
			}
			var extra []byte
			if err := stream.RecvMsg(&extra); !errors.Is(err, io.EOF) {
				return status.Error(codes.InvalidArgument, "expected half-close")
			}
			return nil
		},
	}}
	gs := grpc.NewServer(opts...)
	gs.RegisterService(&desc, nil)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	return lis.Addr().String()
}

func run(t *testing.T, a *Adapter, ctx context.Context, payload map[string]any) *adapterv0.Outcome {
	t.Helper()
	raw, _ := json.Marshal(payload)
	out, err := a.Execute(ctx, "s", &adapterv0.Operation{OpId: 1, Kind: "bidi", Payload: raw})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// Regression (A5): server streaming reads every reply until EOF, and
// metadata is sent.
func TestServerStreamingAndMetadata(t *testing.T) {
	var meta atomic.Value
	addr := startServerStream(t, 5, &meta)
	a := New()
	if err := a.Prepare(context.Background(), nil, nil); err != nil {
		t.Fatal(err)
	}
	out := run(t, a, context.Background(), map[string]any{
		"target": addr, "mode": "server", "messages": []string{"q"},
		"metadata": map[string]string{"x-tenant": "acme"},
	})
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("status %s %s", out.GetStatus(), out.GetErrorMessage())
	}
	frames := decodeFrames(t, out)
	if len(frames) != 5 || frames[0] != "q-0" || frames[4] != "q-4" {
		t.Fatalf("frames %q", frames)
	}
	if got, _ := meta.Load().([]string); len(got) != 1 || got[0] != "acme" {
		t.Fatalf("metadata %v", got)
	}
	if out.GetFirstByteMonoNano() > out.GetCompletedMonoNano() || out.GetFirstByteMonoNano() < out.GetDispatchedMonoNano() {
		t.Fatalf("timestamps %d %d %d", out.GetDispatchedMonoNano(), out.GetFirstByteMonoNano(), out.GetCompletedMonoNano())
	}
}

// Regression (A5): a failed stream carries its gRPC code as NativeCode.
func TestNativeCodeOnFailure(t *testing.T) {
	addr := startFailing(t, codes.FailedPrecondition)
	a := New()
	if err := a.Prepare(context.Background(), nil, nil); err != nil {
		t.Fatal(err)
	}
	out := run(t, a, context.Background(), map[string]any{"target": addr, "messages": []string{"x"}})
	if out.GetStatus() != adapterv0.Status_ERROR || codes.Code(out.GetNativeCode()) != codes.FailedPrecondition {
		t.Fatalf("status %s code %d", out.GetStatus(), out.GetNativeCode())
	}
}

// Regression (H8): grpcstream speaks TLS with a private CA and a client
// certificate.
func TestStreamMutualTLS(t *testing.T) {
	pki := tlstest.New(t)
	addr := startServerStream(t, 1, nil, grpc.Creds(credentials.NewTLS(pki.ServerConfig(true))))
	a := New()
	if err := a.Prepare(context.Background(), nil, map[string]string{"tls.ca_file": pki.CAFile}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if out := run(t, a, ctx, map[string]any{"target": addr, "mode": "server", "messages": []string{"q"}}); out.GetStatus() == adapterv0.Status_OK {
		t.Fatal("mTLS server accepted a client without a certificate")
	}
	if err := a.Prepare(context.Background(), nil, map[string]string{
		"tls.ca_file": pki.CAFile, "tls.cert_file": pki.ClientCert, "tls.key_file": pki.ClientKey,
	}); err != nil {
		t.Fatal(err)
	}
	out := run(t, a, context.Background(), map[string]any{"target": addr, "mode": "server", "messages": []string{"q"}})
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("status %s %s", out.GetStatus(), out.GetErrorMessage())
	}
}

// Regression (A1): default_timeout bounds a stream whose step set none.
func TestStreamDefaultTimeout(t *testing.T) {
	addr := startServerStream(t, 1, nil)
	a := New()
	if err := a.Prepare(context.Background(), nil, map[string]string{"default_timeout": "150ms"}); err != nil {
		t.Fatal(err)
	}
	done := make(chan *adapterv0.Outcome, 1)
	go func() {
		done <- run(t, a, context.Background(), map[string]any{"target": addr, "mode": "server", "messages": []string{"block"}})
	}()
	select {
	case out := <-done:
		if out.GetStatus() != adapterv0.Status_TIMEOUT {
			t.Fatalf("status %s", out.GetStatus())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("stream without a deadline was not bounded")
	}
}
