package kafka

import (
	"context"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
)

// A produce op queued without credit and then named by a Cancel frame is
// not produced: it is answered CANCELLED without running, as the adapter
// SDK does (TestCancelDropsQueuedOps), not produced once credit arrives.
func TestCancelledQueuedProduceNotRun(t *testing.T) {
	c := startServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := c.Execute(ctx)
	if err != nil {
		t.Fatal(err)
	}
	send := func(f *adapterv0.ExecuteFrame) {
		if err := stream.Send(f); err != nil {
			t.Fatal(err)
		}
	}
	send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Op{Op: &adapterv0.Operation{
		OpId: 1, Kind: "produce", Payload: []byte(`{"topic":"cx","value":"v"}`),
	}}})
	send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Cancel{Cancel: &adapterv0.Cancel{OpId: 1}}})
	time.Sleep(50 * time.Millisecond)
	send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Credit{Credit: &adapterv0.Credit{WindowOps: 1}}})
	for {
		fr, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		out := fr.GetOutcome()
		if out == nil {
			continue
		}
		if out.GetStatus() != adapterv0.Status_CANCELLED {
			t.Fatalf("cancelled queued op answered %s (captures %s): the record was produced after its cancel", out.GetStatus(), out.GetCapturesJson())
		}
		return
	}
}

// A Cancel frame with neither op_id nor cancel_bound names no op, as in the
// adapter SDK's matchCancel: the queued op still runs once credit arrives.
func TestEmptyCancelNamesNoOp(t *testing.T) {
	c := startServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := c.Execute(ctx)
	if err != nil {
		t.Fatal(err)
	}
	send := func(f *adapterv0.ExecuteFrame) {
		if err := stream.Send(f); err != nil {
			t.Fatal(err)
		}
	}
	send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Op{Op: &adapterv0.Operation{
		OpId: 1, Kind: "produce", Payload: []byte(`{"topic":"cx","value":"v"}`),
	}}})
	send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Cancel{Cancel: &adapterv0.Cancel{}}})
	time.Sleep(50 * time.Millisecond)
	send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Credit{Credit: &adapterv0.Credit{WindowOps: 1}}})
	for {
		fr, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		out := fr.GetOutcome()
		if out == nil {
			continue
		}
		if out.GetStatus() != adapterv0.Status_OK {
			t.Fatalf("op after an empty Cancel answered %s, want OK", out.GetStatus())
		}
		return
	}
}
