package kafka

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net"
	"strings"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

func startServer(t *testing.T) adapterv0.AdapterClient {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	adapterv0.RegisterAdapterServer(srv, New(NewMemory()))
	go func() { _ = srv.Serve(lis) }()
	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		srv.Stop()
	})
	return adapterv0.NewAdapterClient(conn)
}

type captureWire struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Offset    int64  `json:"offset"`
	Key       string `json:"key"`
}

type eventWire struct {
	Topic         string `json:"topic"`
	Partition     int32  `json:"partition"`
	Offset        int64  `json:"offset"`
	Key           string `json:"key"`
	Value         string `json:"value"`
	ValueEncoding string `json:"value_encoding"`
}

func produce(t *testing.T, c adapterv0.AdapterClient, kind string, payload any) *adapterv0.Outcome {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := c.Execute(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Credit{
		Credit: &adapterv0.Credit{WindowOps: 8},
	}}); err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Op{
		Op: &adapterv0.Operation{OpId: 1, Kind: kind, Payload: body},
	}}); err != nil {
		t.Fatal(err)
	}
	for {
		frame, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if out := frame.GetOutcome(); out != nil {
			return out
		}
	}
}

func subscribeOne(t *testing.T, c adapterv0.AdapterClient, topic, group string) eventWire {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req := &adapterv0.SubscribeRequest{SubscriptionId: 1, Channel: "kafka:" + topic}
	if group != "" {
		raw, err := json.Marshal(map[string]string{"group": group})
		if err != nil {
			t.Fatal(err)
		}
		req.FilterJson = raw
	}
	stream, err := c.Subscribe(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	var ev eventWire
	if err := json.Unmarshal(frame.GetPayload(), &ev); err != nil {
		t.Fatalf("payload %s: %v", frame.GetPayload(), err)
	}
	return ev
}

func TestProduceThenSubscribe(t *testing.T) {
	c := startServer(t)
	out := produce(t, c, "produce", map[string]string{
		"topic": "orders", "key": "k", "value": "v", "acks": "all",
	})
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("status %s: %s", out.GetStatus(), out.GetErrorMessage())
	}
	var cap captureWire
	if err := json.Unmarshal(out.GetCapturesJson(), &cap); err != nil {
		t.Fatal(err)
	}
	if cap.Topic != "orders" || cap.Key != "k" || cap.Partition != 0 || cap.Offset != 0 {
		t.Fatalf("captures %+v", cap)
	}
	ev := subscribeOne(t, c, "orders", "")
	if ev.Key != "k" || ev.Value != "v" || ev.Topic != "orders" || ev.Offset != 0 {
		t.Fatalf("event %+v", ev)
	}
}

func TestTwoGroupsObserveRecord(t *testing.T) {
	c := startServer(t)
	out := produce(t, c, "produce", map[string]string{
		"topic": "orders", "key": "k", "value": "v",
	})
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("status %s: %s", out.GetStatus(), out.GetErrorMessage())
	}
	for _, group := range []string{"a", "b"} {
		ev := subscribeOne(t, c, "orders", group)
		if ev.Key != "k" || ev.Value != "v" {
			t.Fatalf("group %s event %+v", group, ev)
		}
	}
}

func TestValidateRejectsStep(t *testing.T) {
	c := startServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	bad, err := c.Validate(ctx, &adapterv0.ValidateRequest{
		Kinds: []*adapterv0.OperationKind{{Name: "step"}, {Name: "produce"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if bad.GetOk() || len(bad.GetErrors()) == 0 {
		t.Fatalf("validate step: %+v", bad)
	}
	ok, err := c.Validate(ctx, &adapterv0.ValidateRequest{
		Kinds: []*adapterv0.OperationKind{{Name: "produce"}, {Name: "consume"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !ok.GetOk() || len(ok.GetErrors()) != 0 {
		t.Fatalf("validate produce: %+v", ok)
	}
}

func TestPrepareSecretAbsentFromDescribeAndCaptures(t *testing.T) {
	const secret = "sasl-password-9f3c1b7e"
	c := startServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	prep, err := c.Prepare(ctx, &adapterv0.PrepareRequest{
		Secrets: map[string]string{"sasl.password": secret},
		Config:  map[string]string{"broker": "memory"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !prep.GetReady() {
		t.Fatalf("prepare: %s", prep.GetErrorMessage())
	}
	desc, err := c.Describe(ctx, &adapterv0.DescribeRequest{})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := proto.Marshal(desc)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), secret) {
		t.Fatal("describe contains secret")
	}
	for k, v := range desc.GetLimits() {
		if strings.Contains(k, secret) || strings.Contains(v, secret) {
			t.Fatalf("limits contain secret: %s=%s", k, v)
		}
	}
	for _, kind := range desc.GetKinds() {
		if strings.Contains(kind.GetJsonSchema(), secret) || strings.Contains(kind.GetName(), secret) {
			t.Fatalf("schema contains secret: %+v", kind)
		}
	}
	out := produce(t, c, "produce", map[string]string{
		"topic": "orders", "key": "k", "value": "v", "acks": "",
	})
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("status %s: %s", out.GetStatus(), out.GetErrorMessage())
	}
	if strings.Contains(string(out.GetCapturesJson()), secret) {
		t.Fatalf("captures contain secret: %s", out.GetCapturesJson())
	}
	if strings.Contains(out.GetErrorMessage(), secret) {
		t.Fatalf("error contains secret: %s", out.GetErrorMessage())
	}
}

func TestPrepareFranzWithoutBrokersNotReady(t *testing.T) {
	c := startServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	prep, err := c.Prepare(ctx, &adapterv0.PrepareRequest{
		Config: map[string]string{"broker": "franz"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if prep.GetReady() {
		t.Fatal("franz without brokers was ready")
	}
	prep, err = c.Prepare(ctx, &adapterv0.PrepareRequest{
		Config: map[string]string{"broker": "franz", "brokers": " , "},
	})
	if err != nil {
		t.Fatal(err)
	}
	if prep.GetReady() {
		t.Fatal("blank brokers were ready")
	}
}

func TestProduceRejectsEmptyTopicBadAcksAndUnknownKind(t *testing.T) {
	c := startServer(t)
	empty := produce(t, c, "produce", map[string]string{"topic": "", "key": "k", "value": "v"})
	if empty.GetStatus() != adapterv0.Status_REJECTED {
		t.Fatalf("empty topic status %s", empty.GetStatus())
	}
	acks := produce(t, c, "produce", map[string]string{"topic": "t", "acks": "1", "value": "v"})
	if acks.GetStatus() != adapterv0.Status_REJECTED {
		t.Fatalf("acks status %s", acks.GetStatus())
	}
	unknown := produce(t, c, "step", map[string]string{"topic": "t"})
	if unknown.GetStatus() != adapterv0.Status_REJECTED {
		t.Fatalf("unknown status %s", unknown.GetStatus())
	}
}

func TestValueB64RoundTrip(t *testing.T) {
	c := startServer(t)
	out := produce(t, c, "produce", map[string]string{
		"topic": "orders", "key": "k", "value_b64": base64.StdEncoding.EncodeToString([]byte("v")),
	})
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("status %s: %s", out.GetStatus(), out.GetErrorMessage())
	}
	ev := subscribeOne(t, c, "orders", "g")
	if ev.Key != "k" || ev.Value != "v" {
		t.Fatalf("event %+v", ev)
	}
}

func TestMemoryCopiesAndGroups(t *testing.T) {
	b := NewMemory()
	t.Cleanup(func() { _ = b.Close() })
	ctx := context.Background()
	val := []byte("v")
	rec, err := b.Produce(ctx, Record{Topic: "t", Key: "k", Value: val})
	if err != nil {
		t.Fatal(err)
	}
	val[0] = 'Q'
	if rec.Offset != 0 || rec.Partition != 0 || string(rec.Value) != "v" {
		t.Fatalf("produced %+v %q", rec, rec.Value)
	}
	for _, group := range []string{"a", "b"} {
		ch, err := b.Consume(ctx, "t", group)
		if err != nil {
			t.Fatal(err)
		}
		got := <-ch
		if got.Key != "k" || string(got.Value) != "v" || got.Offset != 0 {
			t.Fatalf("group %s %+v %q", group, got, got.Value)
		}
	}

	liveCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	live, err := b.Consume(liveCtx, "later", "g")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan Record, 1)
	go func() {
		done <- <-live
	}()
	if _, err := b.Produce(ctx, Record{Topic: "later", Key: "k2", Value: []byte("v2")}); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-done:
		if got.Key != "k2" || string(got.Value) != "v2" {
			t.Fatalf("live %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("live consume timed out")
	}
}

func TestShutdownIdempotent(t *testing.T) {
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	impl := New(NewMemory())
	adapterv0.RegisterAdapterServer(srv, impl)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	c := adapterv0.NewAdapterClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := c.Shutdown(ctx, &adapterv0.ShutdownRequest{Reason: "test"}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Shutdown(ctx, &adapterv0.ShutdownRequest{}); err != nil {
		t.Fatal(err)
	}
	out := produce(t, c, "produce", map[string]string{"topic": "t", "key": "k", "value": "v"})
	if out.GetStatus() == adapterv0.Status_OK {
		t.Fatal("produce succeeded after shutdown")
	}
}
