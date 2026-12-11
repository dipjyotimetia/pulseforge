package grpcstream

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"testing"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// startFailing serves Talk: it echoes every frame, then fails the call with
// code once the client half-closes, so the failure arrives only in trailers.
func startFailing(t *testing.T, code codes.Code) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	desc := EchoServiceDesc
	desc.Streams = []grpc.StreamDesc{{
		StreamName:    "Talk",
		ServerStreams: true,
		ClientStreams: true,
		Handler: func(_ any, stream grpc.ServerStream) error {
			for {
				var req []byte
				err := stream.RecvMsg(&req)
				if errors.Is(err, io.EOF) {
					return status.Error(code, "rejected at end of stream")
				}
				if err != nil {
					return err
				}
				if err := stream.SendMsg(&req); err != nil {
					return err
				}
			}
		},
	}}
	gs := grpc.NewServer()
	gs.RegisterService(&desc, nil)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(func() {
		gs.Stop()
		_ = lis.Close()
	})
	return lis.Addr().String()
}

func TestTrailingStatusAfterCloseSendIsReported(t *testing.T) {
	addr := startFailing(t, codes.FailedPrecondition)
	ctx := context.Background()
	a := New()
	if err := a.Prepare(ctx, nil, nil); err != nil {
		t.Fatal(err)
	}
	defer a.Shutdown(ctx)
	payload, _ := json.Marshal(map[string]any{"target": addr, "messages": []string{"one", "two"}})
	out, err := a.Execute(ctx, "s", &adapterv0.Operation{OpId: 1, Kind: "bidi", Payload: payload})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() == adapterv0.Status_OK {
		t.Fatal("a failure status sent after the last reply must fail the op")
	}
	if out.GetErrorMessage() == "" {
		t.Fatalf("outcome %+v", out)
	}
}

// A server that ends the call before reading every message: SendMsg sees
// io.EOF, and the op must report the server's status, not a bare EOF.
func TestSendAfterServerEndReportsStatus(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	desc := EchoServiceDesc
	desc.Streams = []grpc.StreamDesc{{
		StreamName: "Talk", ServerStreams: true, ClientStreams: true,
		Handler: func(_ any, stream grpc.ServerStream) error {
			return status.Error(codes.ResourceExhausted, "busy")
		},
	}}
	gs := grpc.NewServer()
	gs.RegisterService(&desc, nil)
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, err = exchange(context.Background(), conn, defaultMethod, "bidi", []string{"a", "b", "c", "d"})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("err %v, want ResourceExhausted", err)
	}
}
