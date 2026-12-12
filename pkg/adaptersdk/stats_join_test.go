package adaptersdk

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"google.golang.org/grpc"
)

type nopHandler struct{}

func (nopHandler) Describe(context.Context) (*adapterv0.AdapterDescriptor, error) {
	return &adapterv0.AdapterDescriptor{}, nil
}

func (nopHandler) Validate(context.Context, *adapterv0.ValidateRequest) (*adapterv0.ValidateResponse, error) {
	return &adapterv0.ValidateResponse{Ok: true}, nil
}

func (nopHandler) Prepare(context.Context, *adapterv0.PrepareRequest) (*adapterv0.PrepareResponse, error) {
	return &adapterv0.PrepareResponse{Ready: true}, nil
}

func (nopHandler) Execute(_ context.Context, op *adapterv0.Operation) (*adapterv0.Outcome, error) {
	return &adapterv0.Outcome{OpId: op.GetOpId(), Status: adapterv0.Status_OK}, nil
}

func (nopHandler) Shutdown(context.Context, *adapterv0.ShutdownRequest) (*adapterv0.ShutdownResponse, error) {
	return &adapterv0.ShutdownResponse{}, nil
}

// slowStatsStream ends its input as soon as a stats frame starts going
// out, and records a stats Send that finishes after Execute returned.
type slowStatsStream struct {
	grpc.ServerStream
	ctx      context.Context
	sending  chan struct{}
	once     sync.Once
	returned atomic.Bool
	late     atomic.Bool
}

func (s *slowStatsStream) Context() context.Context { return s.ctx }

func (s *slowStatsStream) Recv() (*adapterv0.ExecuteFrame, error) {
	<-s.sending
	return nil, io.EOF
}

func (s *slowStatsStream) Send(f *adapterv0.OutcomeFrame) error {
	if f.GetStats() == nil {
		return nil
	}
	s.once.Do(func() { close(s.sending) })
	time.Sleep(100 * time.Millisecond)
	if s.returned.Load() {
		s.late.Store(true)
	}
	return nil
}

// Regression: Execute waits for the stats goroutine, so no stats frame is
// sent on a stream whose handler has returned (grpc-go forbids it).
func TestExecuteJoinsStatsSender(t *testing.T) {
	prev := statsInterval
	statsInterval = 5 * time.Millisecond
	t.Cleanup(func() { statsInterval = prev })

	s := &slowStatsStream{ctx: t.Context(), sending: make(chan struct{})}
	svc := &adapterSvc{h: nopHandler{}}
	if err := svc.Execute(s); err != nil {
		t.Fatal(err)
	}
	s.returned.Store(true)
	time.Sleep(200 * time.Millisecond)
	if s.late.Load() {
		t.Fatal("a stats frame was sent after Execute returned")
	}
}
