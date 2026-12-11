package host_test

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/conformance/adapter/host"
	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/internal/adapters/kafka"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

func serve(t *testing.T, register func(*grpc.Server)) *grpc.ClientConn {
	t.Helper()
	lis := bufconn.Listen(bufSize)
	srv := grpc.NewServer()
	register(srv)
	go func() { _ = srv.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		srv.Stop()
	})
	return conn
}

// Regression: an adapter without an echo kind (here Kafka) is certified on
// the kinds it declares.
func TestThirdPartyKinds(t *testing.T) {
	conn := serve(t, func(s *grpc.Server) { adapterv0.RegisterAdapterServer(s, kafka.New(kafka.NewMemory())) })
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	err := host.Run(ctx, host.RunOptions{
		Conn:          conn,
		Kinds:         []host.KindCase{{Name: "produce", Shape: "Send", Payload: []byte(`{"topic":"conf","value":"v"}`), RequireCaptures: true}},
		PrepareConfig: map[string]string{"broker": "memory"},
	})
	if err != nil {
		t.Fatal(err)
	}

	conn = serve(t, func(s *grpc.Server) { adapterv0.RegisterAdapterServer(s, kafka.New(kafka.NewMemory())) })
	err = host.Run(ctx, host.RunOptions{Conn: conn})
	if err == nil || !strings.Contains(err.Error(), "missing echo kind") {
		t.Fatalf("default kinds against kafka: %v", err)
	}
	conn = serve(t, func(s *grpc.Server) { adapterv0.RegisterAdapterServer(s, kafka.New(kafka.NewMemory())) })
	err = host.Run(ctx, host.RunOptions{Conn: conn, Kinds: []host.KindCase{{Name: "produce", Payload: []byte(`{}`)}}})
	if err == nil || !strings.Contains(err.Error(), "shape") {
		t.Fatalf("wrong shape: %v", err)
	}
}
