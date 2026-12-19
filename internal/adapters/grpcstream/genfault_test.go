package grpcstream

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"syscall"
	"testing"

	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A server that ends a stream with a status whose text names a resource
// limit is the target failing, not the generator (H1).
func TestServerStatusAboutResourcesIsTargetError(t *testing.T) {
	for _, text := range []string{
		"socket: too many open files",
		"dial tcp: connect: cannot assign requested address",
		"listen tcp: bind: address already in use",
	} {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		desc := EchoServiceDesc
		desc.Streams = []grpc.StreamDesc{{
			StreamName: "Talk", ServerStreams: true, ClientStreams: true,
			Handler: func(_ any, stream grpc.ServerStream) error {
				return status.Error(codes.Unavailable, text)
			},
		}}
		gs := grpc.NewServer()
		gs.RegisterService(&desc, nil)
		go func() { _ = gs.Serve(lis) }()
		ctx := context.Background()
		a := New()
		if err := a.Prepare(ctx, nil, nil); err != nil {
			t.Fatal(err)
		}
		payload, _ := json.Marshal(map[string]any{"target": lis.Addr().String(), "messages": []string{"one"}})
		out, err := a.Execute(ctx, "s", &adapterv0.Operation{OpId: 1, Kind: "bidi", Payload: payload})
		_ = a.Shutdown(ctx)
		gs.Stop()
		if err != nil {
			t.Fatal(err)
		}
		if out.GetStatus() != adapterv0.Status_ERROR {
			t.Fatalf("%q: status %s class %s, want ERROR", text, out.GetStatus(), out.GetErrorClass())
		}
	}
}

func TestClassifyGeneratorFaultNeedsErrno(t *testing.T) {
	ctx := context.Background()
	server := status.Error(codes.Unavailable, "too many open files")
	if st, _, _ := classify(ctx, server, false); st != adapterv0.Status_ERROR {
		t.Fatalf("server status: %s", st)
	}
	if st, _, _ := classify(ctx, server, true); st != adapterv0.Status_GENERATOR_FAULT {
		t.Fatalf("dial fault: %s", st)
	}
	local := &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.EADDRNOTAVAIL)}
	if st, _, _ := classify(ctx, local, false); st != adapterv0.Status_GENERATOR_FAULT {
		t.Fatalf("local errno: %s", st)
	}
	if st, _, _ := classify(ctx, errors.New("socket: too many open files"), false); st == adapterv0.Status_GENERATOR_FAULT {
		t.Fatal("text alone must not be a generator fault")
	}
}
