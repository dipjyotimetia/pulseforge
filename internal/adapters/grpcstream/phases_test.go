package grpcstream

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/opmeta"
	"google.golang.org/grpc"
)

var streamPhases = []string{"blocked", "connect", "sending", "waiting", "receiving"}

const slowReply = 30 * time.Millisecond

// startSlowEcho serves /slow.Echo/Talk: each frame is echoed slowReply
// after it arrives.
func startSlowEcho(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	gs.RegisterService(&grpc.ServiceDesc{
		ServiceName: "slow.Echo",
		HandlerType: (*echoService)(nil),
		Streams: []grpc.StreamDesc{{
			StreamName: "Talk", ServerStreams: true, ClientStreams: true,
			Handler: func(_ any, stream grpc.ServerStream) error {
				for {
					var req []byte
					if err := stream.RecvMsg(&req); errors.Is(err, io.EOF) {
						return nil
					} else if err != nil {
						return err
					}
					time.Sleep(slowReply)
					if err := stream.SendMsg(&req); err != nil {
						return err
					}
				}
			},
		}},
	}, nil)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	return lis.Addr().String()
}

func assertStreamPhases(t *testing.T, out *adapterv0.Outcome) map[string]int64 {
	t.Helper()
	ph := out.GetPhasesNano()
	if len(ph) != len(streamPhases) {
		t.Fatalf("phases %v, want %v", ph, streamPhases)
	}
	var sum int64
	for _, k := range streamPhases {
		v, ok := ph[k]
		if !ok || v < 0 {
			t.Fatalf("phase %s = %d (present %v)", k, v, ok)
		}
		sum += v
	}
	if total := out.GetCompletedMonoNano() - out.GetDispatchedMonoNano(); sum > total {
		t.Fatalf("phases sum %d > op duration %d: %v", sum, total, ph)
	}
	return ph
}

func runMeasured(t *testing.T, a *Adapter, payload map[string]any) (*adapterv0.Outcome, int64, int64) {
	t.Helper()
	raw, _ := json.Marshal(payload)
	op := &opmeta.Op{}
	out, err := a.Execute(opmeta.With(t.Context(), op), "", &adapterv0.Operation{OpId: 1, Kind: "bidi", Payload: raw})
	if err != nil {
		t.Fatal(err)
	}
	sent, recv := op.Bytes()
	return out, sent, recv
}

func TestStreamPhasesAndBytes(t *testing.T) {
	addr := startSlowEcho(t)
	a := New()
	if err := a.Prepare(t.Context(), nil, nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Shutdown(context.Background()) })
	payload := map[string]any{"target": addr, "method": "/slow.Echo/Talk", "messages": []string{"a", "bbbb"}}

	cold, sent, recv := runMeasured(t, a, payload)
	if cold.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("status %s %s", cold.GetStatus(), cold.GetErrorMessage())
	}
	ph := assertStreamPhases(t, cold)
	t.Logf("cold phases %v bytes sent=%d recv=%d", ph, sent, recv)
	if ph["connect"] <= 0 {
		t.Fatalf("first stream dialled: %v", ph)
	}
	// Two frames each way: 5-byte prefix plus 1 and 4 bytes.
	const frames int64 = 5 + 1 + 5 + 4
	if sent < frames+int64(len("/slow.Echo/Talk")) || recv < frames || sent > frames+1000 || recv > frames+1000 {
		t.Fatalf("bytes sent=%d recv=%d", sent, recv)
	}

	warm, _, _ := runMeasured(t, a, payload)
	ph = assertStreamPhases(t, warm)
	t.Logf("warm phases %v", ph)
	if ph["connect"] != 0 {
		t.Fatalf("warm connection: %v", ph)
	}
	// waiting: first message -> first reply; receiving: the rest of the
	// stream, which holds the second exchange.
	if ph["waiting"] < int64(slowReply) || ph["receiving"] < int64(slowReply) || ph["sending"] <= 0 {
		t.Fatalf("warm: %v", ph)
	}
}

func TestStreamPhasesOnFailure(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dead := ln.Addr().String()
	_ = ln.Close()
	a := New()
	if err := a.Prepare(t.Context(), nil, nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Shutdown(context.Background()) })
	out, sent, _ := runMeasured(t, a, map[string]any{"target": dead, "messages": []string{"x"}})
	if out.GetStatus() == adapterv0.Status_OK {
		t.Fatal("stream to a closed port succeeded")
	}
	ph := assertStreamPhases(t, out)
	if ph["sending"] != 0 || ph["waiting"] != 0 || ph["receiving"] != 0 || sent != 0 {
		t.Fatalf("refused: %v sent=%d", ph, sent)
	}

	// Rejected before any connection: every phase present and 0.
	out, _, _ = runMeasured(t, a, map[string]any{"target": "192.0.2.1:1"})
	if out.GetStatus() != adapterv0.Status_REJECTED {
		t.Fatalf("status %s", out.GetStatus())
	}
	for k, v := range assertStreamPhases(t, out) {
		if v != 0 {
			t.Fatalf("rejected op phase %s = %d", k, v)
		}
	}
}
