package adaptersdk_test

import (
	"context"
	"errors"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	sdk "github.com/dipjyotimetia/pulseforge/pkg/adaptersdk"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestServeRejectsMissingArguments(t *testing.T) {
	lis := bufconn.Listen(1024)
	t.Cleanup(func() { _ = lis.Close() })
	tests := []struct {
		name string
		ctx  context.Context
		lis  *bufconn.Listener
		h    sdk.Handler
	}{
		{name: "nil context", lis: lis, h: echoHandler{}},
		{name: "nil listener", ctx: t.Context(), h: echoHandler{}},
		{name: "nil handler", ctx: t.Context(), lis: lis},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var err error
			if tt.lis == nil {
				err = sdk.Serve(tt.ctx, nil, tt.h)
			} else {
				err = sdk.Serve(tt.ctx, tt.lis, tt.h)
			}
			if err == nil {
				t.Fatal("Serve accepted a missing argument")
			}
		})
	}
}

type failingShutdown struct{ echoHandler }

func (failingShutdown) Shutdown(context.Context, *adapterv0.ShutdownRequest) (*adapterv0.ShutdownResponse, error) {
	return nil, errors.New("shutdown failed")
}

func TestServeJoinsShutdownError(t *testing.T) {
	lis := bufconn.Listen(1024)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := sdk.Serve(ctx, lis, failingShutdown{})
	if !errors.Is(err, context.Canceled) || err.Error() != "context canceled; shutdown: shutdown failed" {
		t.Fatalf("Serve = %v", err)
	}
}

func TestSessionsAndSubscribe(t *testing.T) {
	conn := serveBuf(t, echoHandler{})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cli := adapterv0.NewAdapterClient(conn)

	stream, err := cli.Sessions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	send := func(c *adapterv0.SessionCommand) {
		t.Helper()
		if err := stream.Send(c); err != nil {
			t.Fatal(err)
		}
	}
	send(&adapterv0.SessionCommand{Command: &adapterv0.SessionCommand_Open{Open: &adapterv0.SessionOpen{SessionKey: "k1"}}})
	ev, err := stream.Recv()
	if err != nil || ev.GetReady().GetSessionKey() != "k1" {
		t.Fatalf("open: %v %v", ev, err)
	}
	send(&adapterv0.SessionCommand{Command: &adapterv0.SessionCommand_Ping{Ping: &adapterv0.SessionPing{}}})
	ev, err = stream.Recv()
	if err != nil || ev.GetPong() == nil || ev.GetPong().GetMonoNano() <= 0 {
		t.Fatalf("ping: %v %v", ev, err)
	}
	send(&adapterv0.SessionCommand{Command: &adapterv0.SessionCommand_Close{Close: &adapterv0.SessionClose{SessionKey: "k1"}}})
	if _, err := stream.Recv(); err == nil {
		t.Fatal("stream still open after close")
	}

	sub, err := cli.Subscribe(ctx, &adapterv0.SubscribeRequest{Channel: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sub.Recv(); status.Code(err) != codes.Unimplemented {
		t.Fatalf("subscribe = %v, want Unimplemented", err)
	}
}

// Ops queued without credit are answered CANCELLED when a cancel frame
// names them, without ever reaching the handler.
func TestCancelDropsQueuedOps(t *testing.T) {
	tests := []struct {
		name      string
		cancel    *adapterv0.Cancel
		wantIDs   []uint64
		remaining int
	}{
		{name: "by id", cancel: &adapterv0.Cancel{OpId: 2}, wantIDs: []uint64{2}},
		{name: "by bound", cancel: &adapterv0.Cancel{CancelBound: 2}, wantIDs: []uint64{1, 2}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn := serveBuf(t, blockHandler{})
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			stream, err := adapterv0.NewAdapterClient(conn).Execute(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for id := uint64(1); id <= 3; id++ {
				if err := stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Op{Op: &adapterv0.Operation{OpId: id, Kind: "echo"}}}); err != nil {
					t.Fatal(err)
				}
			}
			if err := stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Cancel{Cancel: tt.cancel}}); err != nil {
				t.Fatal(err)
			}
			got := map[uint64]bool{}
			for len(got) < len(tt.wantIDs) {
				fr, err := stream.Recv()
				if err != nil {
					t.Fatal(err)
				}
				out := fr.GetOutcome()
				if out == nil {
					continue
				}
				if out.GetStatus() != adapterv0.Status_CANCELLED {
					t.Fatalf("op %d status %s", out.GetOpId(), out.GetStatus())
				}
				got[out.GetOpId()] = true
			}
			for _, id := range tt.wantIDs {
				if !got[id] {
					t.Fatalf("op %d not cancelled; got %v", id, got)
				}
			}
			_ = stream.CloseSend()
		})
	}
}
