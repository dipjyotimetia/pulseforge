package grpcadapter

import (
	"context"
	"encoding/json"
	"net"
	"strings"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/opmeta"
)

func execMeasured(t *testing.T, a *Adapter, ctx context.Context, target, body string) (*adapterv0.Outcome, int64, int64) {
	t.Helper()
	payload, _ := json.Marshal(map[string]any{
		"target": target, "method": "/echo.Echo/Echo", "body": body,
		"metadata": map[string]string{"x-test": "1"},
	})
	op := &opmeta.Op{}
	out, err := a.Execute(opmeta.With(ctx, op), "", &adapterv0.Operation{OpId: 1, Kind: "unary", Payload: payload})
	if err != nil {
		t.Fatal(err)
	}
	sent, recv := op.Bytes()
	return out, sent, recv
}

func TestUnaryPhasesAndBytes(t *testing.T) {
	addr, _ := startEcho(t)
	a := New()
	if err := a.Prepare(t.Context(), nil, map[string]string{"conns_per_target": "1"}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Shutdown(context.Background()) })

	body := strings.Repeat("p", 100)
	cold, sent, recv := execMeasured(t, a, t.Context(), addr, body)
	if cold.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("status %s %s", cold.GetStatus(), cold.GetErrorMessage())
	}
	assertPhases(t, cold)
	t.Logf("cold phases %v bytes sent=%d recv=%d", cold.GetPhasesNano(), sent, recv)
	if ph := cold.GetPhasesNano(); ph["connect"] <= 0 {
		t.Fatalf("first call dialled: %v", ph)
	}
	// The request message is the 100-byte field plus its tag and length
	// (103) in a 5-byte gRPC frame; the reply echoes it. Headers come on top.
	const framed int64 = 5 + 103
	if sent < framed+int64(len("/echo.Echo/Echo")) || recv < framed {
		t.Fatalf("bytes sent=%d recv=%d", sent, recv)
	}
	if sent > framed+1000 || recv > framed+1000 {
		t.Fatalf("bytes sent=%d recv=%d: headers overcounted", sent, recv)
	}

	warm, _, _ := execMeasured(t, a, t.Context(), addr, "slow")
	if warm.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("status %s %s", warm.GetStatus(), warm.GetErrorMessage())
	}
	assertPhases(t, warm)
	ph := warm.GetPhasesNano()
	t.Logf("warm phases %v", ph)
	if ph["connect"] != 0 {
		t.Fatalf("warm connection: %v", ph)
	}
	if ph["waiting"] < int64(slowReply) {
		t.Fatalf("waiting %d below the server's %v: %v", ph["waiting"], slowReply, ph)
	}
	if ph["sending"] <= 0 || ph["receiving"] <= 0 {
		t.Fatalf("warm: %v", ph)
	}
	// The first response byte is the reply's header, before completion.
	if fb := warm.GetFirstByteMonoNano(); fb-warm.GetDispatchedMonoNano() < int64(slowReply) || fb > warm.GetCompletedMonoNano() {
		t.Fatalf("first byte %d dispatched %d completed %d", fb, warm.GetDispatchedMonoNano(), warm.GetCompletedMonoNano())
	}
}

func TestUnaryPhasesOnFailure(t *testing.T) {
	addr, _ := startEcho(t)
	a := New()
	if err := a.Prepare(t.Context(), nil, map[string]string{"conns_per_target": "1"}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Shutdown(context.Background()) })
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()
	out, _, _ := execMeasured(t, a, ctx, addr, "block")
	if out.GetStatus() != adapterv0.Status_TIMEOUT {
		t.Fatalf("status %s %s", out.GetStatus(), out.GetErrorMessage())
	}
	assertPhases(t, out)
	// The request went out; the op then waited for an answer until the
	// deadline. The server gets the deadline too (grpc-timeout), so its
	// DEADLINE_EXCEEDED trailer can land a moment before the client's own
	// timer fires; the trailer then opens a short receiving phase at the
	// very end. Waiting must still hold the time, and receiving can only be
	// that tail.
	if ph := out.GetPhasesNano(); ph["waiting"] < int64(100*time.Millisecond) || ph["receiving"] > int64(20*time.Millisecond) {
		t.Fatalf("timed out waiting: %v", ph)
	}

	// Nothing listens: the call never gets a stream.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dead := ln.Addr().String()
	_ = ln.Close()
	out, sent, _ := execMeasured(t, a, t.Context(), dead, "x")
	if out.GetStatus() == adapterv0.Status_OK {
		t.Fatal("call to a closed port succeeded")
	}
	assertPhases(t, out)
	if ph := out.GetPhasesNano(); ph["sending"] != 0 || ph["waiting"] != 0 || ph["receiving"] != 0 {
		t.Fatalf("refused: %v", ph)
	}
	if sent != 0 {
		t.Fatalf("refused call sent %d bytes", sent)
	}
}
