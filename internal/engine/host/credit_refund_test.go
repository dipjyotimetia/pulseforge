package host_test

import (
	"context"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/host"
	"github.com/dipjyotimetia/pulseforge/internal/engine/port"
	sdk "github.com/dipjyotimetia/pulseforge/pkg/adaptersdk"
)

// stuckHandler is an SDK handler whose "slow" kind blocks until release
// (as a handler stuck in a call that ignores its context does), and whose
// "fast" kind returns at once. It records the most operations it ran at once.
type stuckHandler struct {
	started chan struct{}
	release chan struct{}
	in, max atomic.Int32
}

func (h *stuckHandler) Describe(context.Context) (*adapterv0.AdapterDescriptor, error) {
	return &adapterv0.AdapterDescriptor{Name: "stuck", ContractVersion: "0.1.0",
		Kinds: []*adapterv0.OperationKind{{Name: "slow", InteractionShape: "Call"}, {Name: "fast", InteractionShape: "Call"}}}, nil
}
func (h *stuckHandler) Validate(context.Context, *adapterv0.ValidateRequest) (*adapterv0.ValidateResponse, error) {
	return &adapterv0.ValidateResponse{Ok: true}, nil
}
func (h *stuckHandler) Prepare(context.Context, *adapterv0.PrepareRequest) (*adapterv0.PrepareResponse, error) {
	return &adapterv0.PrepareResponse{Ready: true}, nil
}
func (h *stuckHandler) Shutdown(context.Context, *adapterv0.ShutdownRequest) (*adapterv0.ShutdownResponse, error) {
	return &adapterv0.ShutdownResponse{}, nil
}
func (h *stuckHandler) Execute(_ context.Context, op *adapterv0.Operation) (*adapterv0.Outcome, error) {
	n := h.in.Add(1)
	defer h.in.Add(-1)
	for {
		m := h.max.Load()
		if n <= m || h.max.CompareAndSwap(m, n) {
			break
		}
	}
	if op.GetKind() == "slow" {
		h.started <- struct{}{}
		<-h.release
	}
	return &adapterv0.Outcome{Status: adapterv0.Status_OK}, nil
}

// The host returns one credit for every outcome it receives, but an
// operation the SDK still held in its queue (waiting for a credit) and then
// dropped on a Cancel never consumed one. Its CANCELLED outcome still earns
// a credit, so the sidecar's window grows past the host's CreditWindow and
// it runs more operations at once than the host granted.
func TestCancelledQueuedOpDoesNotInflateSidecarWindow(t *testing.T) {
	sock := shortSock("credit")
	defer os.Remove(sock)
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	hd := &stuckHandler{started: make(chan struct{}, 4), release: make(chan struct{})}
	sctx, stop := context.WithCancel(context.Background())
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = sdk.Serve(sctx, lis, hd)
	}()
	released := false
	release := func() {
		if !released {
			released = true
			close(hd.release)
		}
	}
	t.Cleanup(func() { release(); stop(); <-served })

	h := host.New(host.Options{CreditWindow: 1})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := h.Dial(ctx, "stuck", sock); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { release(); _ = h.Shutdown(context.Background()) })
	p, err := h.Port("stuck")
	if err != nil {
		t.Fatal(err)
	}

	// A: occupies the sidecar's only credit; the host gives up on it.
	actx, acancel := context.WithCancel(ctx)
	aDone := make(chan struct{})
	go func() {
		defer close(aDone)
		_, _ = p.Execute(actx, port.ExecuteRequest{OpID: 1, Kind: "slow"})
	}()
	<-hd.started
	acancel()
	<-aDone

	// B: sent while A still runs, so the SDK queues it without a credit;
	// then the host cancels it and the SDK drops it from the queue.
	bctx, bcancel := context.WithTimeout(ctx, 100*time.Millisecond)
	out, _ := p.Execute(bctx, port.ExecuteRequest{OpID: 2, Kind: "fast"})
	bcancel()
	if out.GetStatus() == adapterv0.Status_OK {
		t.Fatalf("B ran although the window was full")
	}

	// C: with a window of one and A still running, C must not run.
	cctx, ccancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	out, _ = p.Execute(cctx, port.ExecuteRequest{OpID: 3, Kind: "fast"})
	ccancel()
	release()
	if got := hd.max.Load(); got > 1 {
		t.Fatalf("sidecar ran %d operations at once with a credit window of 1 (C status %s): the dropped queued op's outcome earned an extra credit", got, out.GetStatus())
	}
}
