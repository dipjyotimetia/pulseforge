package host_test

import (
	"context"
	"sync"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/host"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
)

// An inline built-in is not bounded by the credit window: its callers
// (executors and users) are the bound. 2,000 closed-loop users against a
// 256-credit window queued on credits and the run was INVALID for
// backpressure while the generator sat idle.
func TestInlineBuiltinIgnoresCreditWindow(t *testing.T) {
	const window, calls = 2, 16
	h := host.New(host.Options{CreditWindow: window, Clock: port.NewSystem()})
	g := &gateBuiltin{release: make(chan struct{})}
	h.RegisterInline("g", g)
	p, err := h.Port("g")
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := range calls {
		wg.Go(func() {
			_, _ = p.Execute(context.Background(), port.ExecuteRequest{OpID: uint64(i + 1), Kind: "g"})
		})
	}
	deadline := time.Now().Add(5 * time.Second)
	for g.in.Load() < calls && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := g.in.Load(); got != calls {
		t.Fatalf("%d calls in the adapter at once, want all %d (window %d must not apply)", got, calls, window)
	}
	close(g.release)
	wg.Wait()
	if c := p.Credits(); c != window {
		t.Fatalf("credits %d after the calls, want the untouched window %d", c, window)
	}
}

type panicBuiltin struct{ noopBuiltin }

func (panicBuiltin) Execute(context.Context, string, *adapterv0.Operation) (*adapterv0.Outcome, error) {
	panic("boom")
}

// A panic in an inline built-in is an error outcome, not a crashed run.
func TestInlineBuiltinPanicIsError(t *testing.T) {
	h := host.New(host.Options{Clock: port.NewSystem()})
	h.RegisterInline("p", panicBuiltin{})
	p, _ := h.Port("p")
	out, err := p.Execute(context.Background(), port.ExecuteRequest{OpID: 7, Kind: "p"})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_ERROR || out.GetErrorClass() != "panic" || out.GetOpId() != 7 {
		t.Fatalf("outcome %v, want an ERROR of class panic for op 7", out)
	}
}

type keyBuiltin struct {
	noopBuiltin
	got chan string
}

func (k keyBuiltin) Execute(ctx context.Context, _ string, op *adapterv0.Operation) (*adapterv0.Outcome, error) {
	k.got <- opmeta.IdempotencyKey(ctx)
	return &adapterv0.Outcome{OpId: op.GetOpId(), Status: adapterv0.Status_OK}, nil
}

// The request's idempotency key reaches a built-in through its context,
// inline or not, without touching the payload.
func TestIdempotencyKeyReachesBuiltin(t *testing.T) {
	for _, inline := range []bool{true, false} {
		h := host.New(host.Options{Clock: port.NewSystem()})
		k := keyBuiltin{got: make(chan string, 1)}
		if inline {
			h.RegisterInline("k", k)
		} else {
			h.Register("k", k)
		}
		p, _ := h.Port("k")
		ctx := opmeta.With(context.Background(), &opmeta.Op{})
		if _, err := p.Execute(ctx, port.ExecuteRequest{OpID: 1, Kind: "k", Payload: []byte(`{"url":"x"}`), IdempotencyKey: "run-1-2"}); err != nil {
			t.Fatal(err)
		}
		if got := <-k.got; got != "run-1-2" {
			t.Fatalf("inline=%v: key %q, want run-1-2", inline, got)
		}
	}
}
