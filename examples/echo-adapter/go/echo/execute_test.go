package echo

import (
	"context"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

func executeStream(t *testing.T) grpc.BidiStreamingClient[adapterv0.ExecuteFrame, adapterv0.OutcomeFrame] {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	NewServer().Register(srv)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	stream, err := adapterv0.NewAdapterClient(conn).Execute(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return stream
}

// outcomes reads until n outcomes arrived, keyed by op id.
func outcomes(t *testing.T, stream grpc.BidiStreamingClient[adapterv0.ExecuteFrame, adapterv0.OutcomeFrame], n int) map[uint64]*adapterv0.Outcome {
	t.Helper()
	got := map[uint64]*adapterv0.Outcome{}
	for len(got) < n {
		fr, err := stream.Recv()
		if err != nil {
			t.Fatalf("after %d outcomes: %v", len(got), err)
		}
		if out := fr.GetOutcome(); out != nil {
			got[out.GetOpId()] = out
		}
	}
	return got
}

// Regression: deadlines are Unix nanoseconds (the engine's clock), so an
// op whose deadline has passed is answered TIMEOUT. Echo compared them
// with its own process clock and never timed out.
func TestPastDeadlineTimesOut(t *testing.T) {
	stream := executeStream(t)
	send := func(f *adapterv0.ExecuteFrame) {
		t.Helper()
		if err := stream.Send(f); err != nil {
			t.Fatal(err)
		}
	}
	send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Credit{Credit: &adapterv0.Credit{WindowOps: 3}}})
	send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Op{Op: &adapterv0.Operation{
		OpId: 1, Kind: "echo", Payload: []byte("late"), DeadlineMonoNano: time.Now().Add(-time.Second).UnixNano(),
	}}})
	// slow takes 200ms, past a 50ms deadline.
	send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Op{Op: &adapterv0.Operation{
		OpId: 2, Kind: "echo", Payload: []byte("slow"), DeadlineMonoNano: time.Now().Add(50 * time.Millisecond).UnixNano(),
	}}})
	send(&adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Op{Op: &adapterv0.Operation{
		OpId: 3, Kind: "echo", Payload: []byte("on time"), DeadlineMonoNano: time.Now().Add(time.Minute).UnixNano(),
	}}})
	got := outcomes(t, stream, 3)
	for id, want := range map[uint64]adapterv0.Status{1: adapterv0.Status_TIMEOUT, 2: adapterv0.Status_TIMEOUT, 3: adapterv0.Status_OK} {
		if st := got[id].GetStatus(); st != want {
			t.Errorf("op %d status %s, want %s", id, st, want)
		}
	}
}

// registrar captures the server a Register call registers.
type registrar struct{ impl any }

func (r *registrar) RegisterService(_ *grpc.ServiceDesc, impl any) { r.impl = impl }

// serialStream is an Execute stream that records two Sends overlapping.
type serialStream struct {
	grpc.ServerStream
	ctx     context.Context
	in      chan *adapterv0.ExecuteFrame
	inSend  atomic.Int32
	overlap atomic.Bool
	n       atomic.Int32
	want    int32
	done    chan struct{}
}

func (s *serialStream) Context() context.Context { return s.ctx }

func (s *serialStream) Recv() (*adapterv0.ExecuteFrame, error) {
	f, ok := <-s.in
	if !ok {
		return nil, io.EOF
	}
	return f, nil
}

func (s *serialStream) Send(f *adapterv0.OutcomeFrame) error {
	if s.inSend.Add(1) > 1 {
		s.overlap.Store(true)
	}
	time.Sleep(200 * time.Microsecond)
	s.inSend.Add(-1)
	if f.GetOutcome() != nil && s.n.Add(1) == s.want {
		close(s.done)
	}
	return nil
}

// Regression: grpc-go allows one Send at a time on a stream, but echo sent
// each outcome from its op's goroutine with no lock.
func TestOutcomesSentOneAtATime(t *testing.T) {
	var r registrar
	NewServer().Register(&r)
	srv := r.impl.(adapterv0.AdapterServer)

	const n = 50
	s := &serialStream{ctx: t.Context(), in: make(chan *adapterv0.ExecuteFrame, n+1), want: n, done: make(chan struct{})}
	s.in <- &adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Credit{Credit: &adapterv0.Credit{WindowOps: n}}}
	for i := uint64(1); i <= n; i++ {
		s.in <- &adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Op{Op: &adapterv0.Operation{OpId: i, Kind: "echo", Payload: []byte("x")}}}
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.Execute(s) }()
	select {
	case <-s.done:
	case <-time.After(10 * time.Second):
		t.Fatalf("%d of %d outcomes", s.n.Load(), n)
	}
	close(s.in)
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
	if s.overlap.Load() {
		t.Fatal("two Sends ran at once on one stream")
	}
}
