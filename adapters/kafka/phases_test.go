package kafka

import (
	"context"
	"net"
	"testing"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/twmb/franz-go/pkg/kfake"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

func startServerWith(t *testing.T, b Broker) adapterv0.AdapterClient {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	adapterv0.RegisterAdapterServer(srv, New(b))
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
	return adapterv0.NewAdapterClient(conn)
}

// checkProduce checks a produce outcome's phases are exactly names, not
// negative and within the op, and its bytes are key plus value.
func checkProduce(t *testing.T, out *adapterv0.Outcome, names []string, sent int64) map[string]int64 {
	t.Helper()
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("status %s: %s", out.GetStatus(), out.GetErrorMessage())
	}
	ph := out.GetPhasesNano()
	if len(ph) != len(names) {
		t.Fatalf("phases %v, want %v", ph, names)
	}
	var sum int64
	for _, k := range names {
		v, ok := ph[k]
		if !ok || v < 0 {
			t.Fatalf("phase %s = %d (present %v)", k, v, ok)
		}
		sum += v
	}
	if total := out.GetCompletedMonoNano() - out.GetDispatchedMonoNano(); sum > total {
		t.Fatalf("phases sum %d > op duration %d", sum, total)
	}
	if out.GetBytesSent() != sent || out.GetBytesReceived() != 0 {
		t.Fatalf("bytes sent=%d recv=%d, want sent=%d", out.GetBytesSent(), out.GetBytesReceived(), sent)
	}
	return ph
}

func TestProducePhasesAndBytesMemory(t *testing.T) {
	c := startServer(t)
	out := produce(t, c, "produce", map[string]string{"topic": "orders", "key": "kk", "value": "value"})
	checkProduce(t, out, []string{"waiting"}, 2+5)
}

func TestProducePhasesAndBytesFranz(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "orders"))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	b, err := NewFranz(cluster.ListenAddrs(), "test")
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	c := startServerWith(t, b)
	for i := range 2 {
		out := produce(t, c, "produce", map[string]string{"topic": "orders", "key": "k", "value": "abc"})
		ph := checkProduce(t, out, []string{"blocked", "waiting"}, 1+3)
		t.Logf("produce %d phases %v", i, ph)
		// The broker's ack is a network round trip; accepting the record
		// is not the whole op.
		if ph["waiting"] <= 0 {
			t.Fatalf("waiting %v", ph)
		}
	}
}

func TestProducePhasesSplit(t *testing.T) {
	mem := NewMemory()
	if got := producePhases(mem, 100, 0, 150); len(got) != 1 || got["waiting"] != 50 {
		t.Fatalf("memory %v", got)
	}
	f := &franzBroker{}
	for _, tt := range []struct {
		accepted       int64
		blocked, waits int64
	}{
		{120, 20, 30},
		{0, 50, 0},   // never accepted (failed before buffering)
		{200, 50, 0}, // a stamp after the ack is not this record's
	} {
		got := producePhases(f, 100, tt.accepted, 150)
		if got["blocked"] != tt.blocked || got["waiting"] != tt.waits || len(got) != 2 {
			t.Fatalf("accepted %d: %v", tt.accepted, got)
		}
	}
}
