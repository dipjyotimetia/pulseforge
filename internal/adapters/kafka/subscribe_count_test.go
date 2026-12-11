package kafka

import (
	"context"
	"encoding/json"
	"github.com/twmb/franz-go/pkg/kfake"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"net"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
)

// TestSubscribeStopsAtCount models the host's consume op (see
// internal/engine/host executeSubscribe): it opens a Subscribe stream with
// the op payload as filter_json ({"count":1}), takes one event and cancels.
// The next consume op on the same group must get the next record: the
// sidecar stops taking records once the op has its count, so none are
// consumed (and, with franz, marked for commit) without any op seeing them.
func TestSubscribeStopsAtCount(t *testing.T) {
	c := startServer(t)
	for i := 0; i < 3; i++ {
		out := produce(t, c, "produce", map[string]string{"topic": "orders", "key": "k", "value": "v"})
		if out.GetStatus() != adapterv0.Status_OK {
			t.Fatalf("produce %d: %s", i, out.GetStatus())
		}
	}
	consumeOne := func() (int64, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		stream, err := c.Subscribe(ctx, &adapterv0.SubscribeRequest{
			SubscriptionId: 1, Channel: "kafka:orders",
			FilterJson: []byte(`{"topic":"orders","group":"g","count":1}`),
		})
		if err != nil {
			return 0, err
		}
		ev, err := stream.Recv()
		if err != nil {
			return 0, err
		}
		// Let the sidecar's loop run as it would while the host
		// builds the outcome, then end the op.
		time.Sleep(50 * time.Millisecond)
		var w eventWire
		if err := json.Unmarshal(ev.GetPayload(), &w); err != nil {
			return 0, err
		}
		return w.Offset, nil
	}
	off, err := consumeOne()
	if err != nil || off != 0 {
		t.Fatalf("first consume: offset %d err %v", off, err)
	}
	off, err = consumeOne()
	if err != nil {
		t.Fatalf("second consume op (count 1) got no record, want offset 1: %v; records 1 and 2 were consumed by the first op's stream and dropped", err)
	}
	if off != 1 {
		t.Fatalf("second consume op got offset %d, want 1: records between were consumed and dropped", off)
	}
}

// Same as above against a real Kafka protocol (kfake) through franz, where
// a record streamed past the count would be marked for commit and never
// seen by the group again.
func TestSubscribeStopsAtCountFranz(t *testing.T) {
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "orders"))
	if err != nil {
		t.Fatal(err)
	}
	defer cluster.Close()
	b, err := NewFranz(cluster.ListenAddrs(), "test")
	if err != nil {
		t.Fatal(err)
	}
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
	defer func() { _ = conn.Close(); srv.Stop(); _ = b.Close() }()
	c := adapterv0.NewAdapterClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for _, v := range []string{"a", "b", "c"} {
		if _, err := b.Produce(ctx, Record{Topic: "orders", Value: []byte(v)}); err != nil {
			t.Fatal(err)
		}
	}
	consumeOne := func(wait time.Duration) (string, error) {
		sctx, scancel := context.WithTimeout(ctx, wait)
		defer scancel()
		stream, err := c.Subscribe(sctx, &adapterv0.SubscribeRequest{
			SubscriptionId: 1, Channel: "kafka:orders",
			FilterJson: []byte(`{"topic":"orders","group":"g","count":1}`),
		})
		if err != nil {
			return "", err
		}
		ev, err := stream.Recv()
		if err != nil {
			return "", err
		}
		time.Sleep(200 * time.Millisecond)
		var w eventWire
		_ = json.Unmarshal(ev.GetPayload(), &w)
		return w.Value, nil
	}
	if v, err := consumeOne(10 * time.Second); err != nil || v != "a" {
		t.Fatalf("first consume %q %v", v, err)
	}
	v, err := consumeOne(3 * time.Second)
	if err != nil || v != "b" {
		t.Fatalf("second consume op got %q (err %v), want \"b\": records streamed past the op's count were taken from the group and dropped", v, err)
	}
}

// With match, only matching events count toward count, as the host skips
// the rest; the stream ends after count matching events, and the record
// after them stays with the group.
func TestSubscribeCountsMatchingEvents(t *testing.T) {
	c := startServer(t)
	for _, v := range []string{"skip", "hit-1", "skip", "hit-2", "after"} {
		out := produce(t, c, "produce", map[string]string{"topic": "m", "key": "k", "value": v})
		if out.GetStatus() != adapterv0.Status_OK {
			t.Fatalf("produce %s: %s", v, out.GetStatus())
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := c.Subscribe(ctx, &adapterv0.SubscribeRequest{
		SubscriptionId: 1, Channel: "kafka:m",
		FilterJson: []byte(`{"topic":"m","group":"g","count":2,"match":"hit-"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for {
		ev, err := stream.Recv()
		if err != nil {
			break // the sidecar ends the stream at count
		}
		var w eventWire
		if err := json.Unmarshal(ev.GetPayload(), &w); err != nil {
			t.Fatal(err)
		}
		got = append(got, w.Value)
	}
	if want := []string{"skip", "hit-1", "skip", "hit-2"}; len(got) != len(want) || got[1] != "hit-1" || got[3] != "hit-2" {
		t.Fatalf("events %q, want %q", got, want)
	}
	if ev := subscribeOne(t, c, "m", "g"); ev.Value != "after" {
		t.Fatalf("next consume got %q, want after", ev.Value)
	}
}
