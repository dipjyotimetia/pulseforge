package adaptersdk_test

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	sdk "github.com/dipjyotimetia/pulseforge/pkg/adaptersdk"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

type countShutdown struct {
	echoHandler
	calls atomic.Int32
}

func (h *countShutdown) Shutdown(context.Context, *adapterv0.ShutdownRequest) (*adapterv0.ShutdownResponse, error) {
	h.calls.Add(1)
	return &adapterv0.ShutdownResponse{}, nil
}

// Regression: cancelling Serve's context returns promptly and runs
// Handler.Shutdown even while a host keeps its Execute stream open. Before,
// GracefulStop waited on the open stream for ever, so a SIGTERM'd sidecar
// hung.
func TestServeReturnsWithOpenExecuteStream(t *testing.T) {
	lis := bufconn.Listen(1 << 20)
	h := &countShutdown{}
	ctx, cancel := context.WithCancel(t.Context())
	served := make(chan error, 1)
	go func() { served <- sdk.Serve(ctx, lis, h) }()

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	stream, err := adapterv0.NewAdapterClient(conn).Execute(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	// One credit round trip proves the stream is open on the server.
	if err := stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Credit{Credit: &adapterv0.Credit{WindowOps: 1}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatal(err)
	}

	cancel()
	select {
	case <-served:
	case <-time.After(10 * time.Second):
		t.Fatal("Serve did not return while an Execute stream stayed open")
	}
	if n := h.calls.Load(); n != 1 {
		t.Fatalf("Shutdown called %d times, want 1", n)
	}
}
