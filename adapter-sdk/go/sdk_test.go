package sdk_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"testing"
	"time"

	sdk "github.com/dipjyotimetia/pulseforge/adapter-sdk/go"
	"github.com/dipjyotimetia/pulseforge/conformance/adapterkit"
	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

type echoHandler struct{}

func (echoHandler) Describe(context.Context) (*adapterv0.AdapterDescriptor, error) {
	return &adapterv0.AdapterDescriptor{
		Name:            "sdk-echo",
		ContractVersion: "0.1.0",
		Kinds: []*adapterv0.OperationKind{{
			Name:             "echo",
			InteractionShape: "Call",
		}},
	}, nil
}

func (echoHandler) Validate(_ context.Context, req *adapterv0.ValidateRequest) (*adapterv0.ValidateResponse, error) {
	for _, k := range req.GetKinds() {
		if k.GetName() == "step" {
			return &adapterv0.ValidateResponse{Ok: false, Errors: []string{"reserved kind step"}}, nil
		}
	}
	return &adapterv0.ValidateResponse{Ok: true}, nil
}

func (echoHandler) Prepare(context.Context, *adapterv0.PrepareRequest) (*adapterv0.PrepareResponse, error) {
	return &adapterv0.PrepareResponse{Ready: true}, nil
}

func (echoHandler) Execute(_ context.Context, op *adapterv0.Operation) (*adapterv0.Outcome, error) {
	captures, err := json.Marshal(map[string]string{"echo": string(op.GetPayload())})
	if err != nil {
		return nil, err
	}
	return &adapterv0.Outcome{
		OpId:         op.GetOpId(),
		Status:       adapterv0.Status_OK,
		CapturesJson: captures,
	}, nil
}

func (echoHandler) Shutdown(context.Context, *adapterv0.ShutdownRequest) (*adapterv0.ShutdownResponse, error) {
	return &adapterv0.ShutdownResponse{}, nil
}

type blockHandler struct{ echoHandler }

func (blockHandler) Execute(ctx context.Context, _ *adapterv0.Operation) (*adapterv0.Outcome, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func serveBuf(t *testing.T, h sdk.Handler) *grpc.ClientConn {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- sdk.Serve(ctx, lis, h)
	}()
	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		cancel()
		<-errCh
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		cancel()
		<-errCh
	})
	return conn
}

func TestHandlerPassesConformanceKit(t *testing.T) {
	conn := serveBuf(t, echoHandler{})
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	err := adapterkit.Run(ctx, conn, []adapterkit.Case{{
		Kind:    "echo",
		Payload: []byte("hi"),
		Check: func(o *adapterv0.Outcome) error {
			if o.GetStatus() != adapterv0.Status_OK {
				return fmt.Errorf("status %v", o.GetStatus())
			}
			if string(o.GetCapturesJson()) != `{"echo":"hi"}` {
				return fmt.Errorf("captures %s", o.GetCapturesJson())
			}
			return nil
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
}

func TestExecuteCancel(t *testing.T) {
	conn := serveBuf(t, blockHandler{})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cli := adapterv0.NewAdapterClient(conn)
	stream, err := cli.Execute(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Credit{
		Credit: &adapterv0.Credit{WindowOps: 1},
	}}); err != nil {
		t.Fatal(err)
	}
	const opID = uint64(7)
	if err := stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Op{Op: &adapterv0.Operation{
		OpId: opID, Kind: "echo", Payload: []byte("block"),
	}}}); err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Cancel{
		Cancel: &adapterv0.Cancel{OpId: opID},
	}}); err != nil {
		t.Fatal(err)
	}

	timeout := time.After(5 * time.Second)
	for {
		type recvd struct {
			frame *adapterv0.OutcomeFrame
			err   error
		}
		ch := make(chan recvd, 1)
		go func() {
			f, err := stream.Recv()
			ch <- recvd{f, err}
		}()
		select {
		case r := <-ch:
			if r.err != nil {
				t.Fatal(r.err)
			}
			o := r.frame.GetOutcome()
			if o == nil || o.GetOpId() != opID {
				continue
			}
			if o.GetStatus() != adapterv0.Status_CANCELLED {
				t.Fatalf("status %v, want CANCELLED", o.GetStatus())
			}
			if _, err := cli.Shutdown(ctx, &adapterv0.ShutdownRequest{}); err != nil {
				t.Fatal(err)
			}
			if _, err := cli.Shutdown(ctx, &adapterv0.ShutdownRequest{}); err != nil {
				t.Fatal(err)
			}
			return
		case <-timeout:
			t.Fatal("timed out waiting for CANCELLED")
		}
	}
}
