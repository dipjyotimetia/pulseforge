package host

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"google.golang.org/grpc"
)

// expiresAfterDial is an op context whose deadline passes while the dial
// is in flight: the dial wait sees it live, every later check sees it done.
type expiresAfterDial struct {
	context.Context
	calls  atomic.Int32
	closed chan struct{}
}

func newExpiresAfterDial(parent context.Context) *expiresAfterDial {
	c := &expiresAfterDial{Context: parent, closed: make(chan struct{})}
	close(c.closed)
	return c
}

func (c *expiresAfterDial) Done() <-chan struct{} {
	if c.calls.Add(1) == 1 {
		return nil
	}
	return c.closed
}

func (c *expiresAfterDial) Err() error {
	if c.calls.Load() <= 1 {
		return nil
	}
	return context.DeadlineExceeded
}

// lateDialClient records the frames sent on the stream it opens.
type lateDialClient struct {
	adapterv0.AdapterClient
	stream *recordStream
}

func (c *lateDialClient) Execute(ctx context.Context, _ ...grpc.CallOption) (grpc.BidiStreamingClient[adapterv0.ExecuteFrame, adapterv0.OutcomeFrame], error) {
	c.stream = &recordStream{ctx: ctx, sent: make(chan *adapterv0.ExecuteFrame, 16)}
	return c.stream, nil
}

type recordStream struct {
	grpc.ClientStream
	ctx  context.Context
	sent chan *adapterv0.ExecuteFrame
}

func (s *recordStream) Send(f *adapterv0.ExecuteFrame) error {
	s.sent <- f
	return nil
}

func (s *recordStream) Recv() (*adapterv0.OutcomeFrame, error) {
	<-s.ctx.Done()
	return nil, s.ctx.Err()
}

func (s *recordStream) Context() context.Context { return s.ctx }
func (s *recordStream) CloseSend() error         { return nil }

// Regression: when the op that opens the Execute stream expires during the
// dial, the stream may still be installed. It must then carry its opening
// credit, or the sidecar never gets a window and every later op on the
// adapter waits out its deadline.
func TestStreamOpenedByExpiredOpStillSendsCredit(t *testing.T) {
	installed := 0
	for range 60 {
		a := newAdapter("late", Options{CreditWindow: 4})
		opCtx := newExpiresAfterDial(t.Context())
		client := &lateDialClient{}
		a.client = client
		a.healthy = true
		_ = a.ensureStream(opCtx)

		a.mu.Lock()
		live := a.stream != nil
		a.mu.Unlock()
		if live {
			installed++
			select {
			case f := <-client.stream.sent:
				if got := f.GetCredit().GetWindowOps(); got != 4 {
					t.Fatalf("first frame credit = %d, want 4 (frame %v)", got, f)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("stream installed without its opening credit")
			}
		}
		a.stopLife()
	}
	if installed == 0 {
		t.Fatal("no run installed a stream")
	}
}
