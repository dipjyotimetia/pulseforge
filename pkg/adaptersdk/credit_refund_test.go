package adaptersdk_test

import (
	"context"
	"sync"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
)

// recordingBlock blocks every op until its context ends and records which
// op ids reached the handler.
type recordingBlock struct {
	echoHandler
	mu    sync.Mutex
	calls map[uint64]bool
}

func (h *recordingBlock) Execute(ctx context.Context, op *adapterv0.Operation) (*adapterv0.Outcome, error) {
	h.mu.Lock()
	h.calls[op.GetOpId()] = true
	h.mu.Unlock()
	<-ctx.Done()
	return nil, ctx.Err()
}

// The host (internal/engine/host recvLoop) grants one credit back for every
// outcome it receives. An op that the SDK dropped from its queue on a
// Cancel never spent a credit, yet its CANCELLED outcome earns one back, so
// the window grows by one per dropped op and the SDK runs more ops at once
// than the host's window (the contract: "must not run more operations at
// once than the credits it holds").
func TestCancelledQueuedOpDoesNotInflateCreditWindow(t *testing.T) {
	h := &recordingBlock{calls: map[uint64]bool{}}
	conn := serveBuf(t, h)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	stream, err := adapterv0.NewAdapterClient(conn).Execute(ctx)
	if err != nil {
		t.Fatal(err)
	}
	send := func(f *adapterv0.ExecuteFrame) {
		t.Helper()
		if err := stream.Send(f); err != nil {
			t.Fatal(err)
		}
	}
	op := func(id uint64) *adapterv0.ExecuteFrame {
		return &adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Op{Op: &adapterv0.Operation{OpId: id, Kind: "echo"}}}
	}
	cancelOp := func(id uint64) *adapterv0.ExecuteFrame {
		return &adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Cancel{Cancel: &adapterv0.Cancel{OpId: id}}}
	}
	credit := func(n uint32) *adapterv0.ExecuteFrame {
		return &adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Credit{Credit: &adapterv0.Credit{WindowOps: n}}}
	}
	waitOutcome := func(id uint64) {
		t.Helper()
		for {
			fr, err := stream.Recv()
			if err != nil {
				t.Fatal(err)
			}
			if o := fr.GetOutcome(); o != nil && o.GetOpId() == id {
				return
			}
		}
	}

	send(credit(1)) // window of one
	send(op(1))     // runs, holds the only credit
	send(op(2))     // queued: no credit
	send(cancelOp(2))
	waitOutcome(2)
	send(credit(1)) // what the host does for every outcome it receives
	send(op(3))     // the host still has op 1 in flight: op 3 must queue
	send(cancelOp(3))
	waitOutcome(3)

	h.mu.Lock()
	ran := h.calls[3]
	h.mu.Unlock()
	if ran {
		t.Fatal("op 3 ran while op 1 still held the window of 1: the CANCELLED outcome of a queued op earned back a credit it never spent")
	}
	_ = stream.CloseSend()
}
