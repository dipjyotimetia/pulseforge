package grpcadapter

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"syscall"
	"testing"

	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A server (or proxy) that answers with a status whose text names a
// resource limit is the target failing, not the generator (H1).
func TestServerStatusAboutResourcesIsTargetError(t *testing.T) {
	addr, _ := startEcho(t)
	a := New()
	ctx := context.Background()
	if err := a.Prepare(ctx, nil, map[string]string{"conns_per_target": "1"}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Shutdown(ctx) })
	for _, text := range []string{
		"socket: too many open files",
		"connection error: desc = \"transport: Error while dialing: dial tcp: connect: cannot assign requested address\"",
		"bind: address already in use",
	} {
		payload, _ := json.Marshal(map[string]any{"target": addr, "method": "/echo.Echo/Echo", "body": "unavailable:" + text})
		out, err := a.Execute(ctx, "", &adapterv0.Operation{Kind: "unary", Payload: payload})
		if err != nil {
			t.Fatal(err)
		}
		if out.GetStatus() != adapterv0.Status_ERROR || out.GetErrorClass() != "unavailable" {
			t.Fatalf("%q: status %s class %s, want ERROR unavailable", text, out.GetStatus(), out.GetErrorClass())
		}
	}
}

func TestClassifyGeneratorFaultNeedsErrno(t *testing.T) {
	ctx := context.Background()
	server := status.Error(codes.Unavailable, "socket: too many open files")
	if st, _, class, _ := classify(ctx, server, false); st != adapterv0.Status_ERROR || class != "unavailable" {
		t.Fatalf("server status: %s %s", st, class)
	}
	// The connection's own dialer just failed with EMFILE: the
	// Unavailable is the generator's.
	if st, _, class, _ := classify(ctx, server, true); st != adapterv0.Status_GENERATOR_FAULT || class != "generator_fault" {
		t.Fatalf("dial fault: %s %s", st, class)
	}
	// Other codes are the server's answer even then.
	if st, _, _, _ := classify(ctx, status.Error(codes.ResourceExhausted, "too many open files"), true); st != adapterv0.Status_ERROR {
		t.Fatalf("resource_exhausted: %s", st)
	}
	local := &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("socket", syscall.EMFILE)}
	if st, _, _, _ := classify(ctx, local, false); st != adapterv0.Status_GENERATOR_FAULT {
		t.Fatalf("local errno: %s", st)
	}
	if st, _, _, _ := classify(ctx, errors.New("dial tcp: socket: too many open files"), false); st == adapterv0.Status_GENERATOR_FAULT {
		t.Fatal("text alone must not be a generator fault")
	}
}
