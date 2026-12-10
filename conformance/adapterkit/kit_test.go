package adapterkit_test

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/adapters/echo/go/echo"
	"github.com/dipjyotimetia/pulseforge/conformance/adapterkit"
	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

func TestEchoServer(t *testing.T) {
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	echo.NewServer().Register(gs)
	go func() {
		_ = gs.Serve(lis)
	}()

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		gs.Stop()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		gs.Stop()
	})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	err = adapterkit.Run(ctx, conn, []adapterkit.Case{{
		Kind:    "echo",
		Payload: []byte("hi"),
		Check: func(o *adapterv0.Outcome) error {
			if o.GetStatus() != adapterv0.Status_OK {
				return errors.New("status " + o.GetStatus().String())
			}
			if len(o.GetCapturesJson()) == 0 {
				return errors.New("empty captures")
			}
			return nil
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
}
