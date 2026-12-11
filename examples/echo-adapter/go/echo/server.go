// Package echo implements the pulseforge adapter.v0 echo sidecar.
package echo

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"maps"
	"sync"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/examples/echo-adapter/go/mono"
	"google.golang.org/grpc"
)

// MonoNano is the monotonic clock used for operation phase stamps.
var MonoNano = mono.Nano

const (
	contractVersion     = "0.1.0"
	statsInterval       = time.Second
	defaultCreditWindow = 256
)

// Server implements adapter.v0.Adapter for the echo kind.
type Server struct {
	adapterv0.UnimplementedAdapterServer

	mu       sync.Mutex
	prepared bool
	config   map[string]string
}

// NewServer returns an echo adapter server.
func NewServer() *Server {
	return &Server{}
}

// Register registers the server on a gRPC registrar.
func (s *Server) Register(r grpc.ServiceRegistrar) {
	adapterv0.RegisterAdapterServer(r, s)
}

func (s *Server) Describe(context.Context, *adapterv0.DescribeRequest) (*adapterv0.AdapterDescriptor, error) {
	return &adapterv0.AdapterDescriptor{
		Name:            "pulseforge-echo",
		ContractVersion: contractVersion,
		SessionModel:    "none",
		Kinds: []*adapterv0.OperationKind{
			{Name: "echo", InteractionShape: "Call", JsonSchema: `{"type":"object","properties":{"payload":{"type":"string"}}}`},
		},
		Limits: map[string]string{
			"credit_window":       "256",
			"stats_interval_nano": "1000000000",
			"deadline_grace_nano": "10000000",
		},
	}, nil
}

func (s *Server) Validate(_ context.Context, req *adapterv0.ValidateRequest) (*adapterv0.ValidateResponse, error) {
	for _, k := range req.GetKinds() {
		if k.GetName() == "step" {
			return &adapterv0.ValidateResponse{Ok: false, Errors: []string{"reserved kind step"}}, nil
		}
	}
	return &adapterv0.ValidateResponse{Ok: true}, nil
}

func (s *Server) Prepare(_ context.Context, req *adapterv0.PrepareRequest) (*adapterv0.PrepareResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if req.GetConfig() == nil {
		return &adapterv0.PrepareResponse{Ready: false, ErrorMessage: "config required"}, nil
	}
	s.config = make(map[string]string, len(req.GetConfig()))
	maps.Copy(s.config, req.GetConfig())
	s.prepared = true
	return &adapterv0.PrepareResponse{Ready: true}, nil
}

func (s *Server) Sessions(stream grpc.BidiStreamingServer[adapterv0.SessionCommand, adapterv0.SessionEvent]) error {
	for {
		cmd, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		switch c := cmd.GetCommand().(type) {
		case *adapterv0.SessionCommand_Open:
			_ = stream.Send(&adapterv0.SessionEvent{Event: &adapterv0.SessionEvent_Ready{
				Ready: &adapterv0.SessionReady{SessionKey: c.Open.GetSessionKey()},
			}})
		case *adapterv0.SessionCommand_Ping:
			_ = stream.Send(&adapterv0.SessionEvent{Event: &adapterv0.SessionEvent_Pong{
				Pong: &adapterv0.SessionPong{MonoNano: MonoNano()},
			}})
		case *adapterv0.SessionCommand_Close:
			return nil
		}
	}
}

func (s *Server) Execute(stream grpc.BidiStreamingServer[adapterv0.ExecuteFrame, adapterv0.OutcomeFrame]) error {
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()

	type activeOp struct {
		cancel context.CancelFunc
	}

	var (
		mu         sync.Mutex
		credits    uint32
		inFlight   uint32
		queueDepth uint32
		errors     uint64
		active     = make(map[uint64]activeOp)
		wg         sync.WaitGroup
		pendingOps []*adapterv0.Operation
		frames     = make(chan *adapterv0.ExecuteFrame, 64)
	)

	sendOutcome := func(out *adapterv0.Outcome) {
		_ = stream.Send(&adapterv0.OutcomeFrame{Frame: &adapterv0.OutcomeFrame_Outcome{Outcome: out}})
	}

	sendStats := func() error {
		mu.Lock()
		st := &adapterv0.AdapterStats{QueueDepth: queueDepth, InFlight: inFlight, Errors: errors}
		mu.Unlock()
		return stream.Send(&adapterv0.OutcomeFrame{Frame: &adapterv0.OutcomeFrame_Stats{Stats: st}})
	}

	// The reader is the only sender on frames and closes it on every exit,
	// so the dispatch loop always ends.
	go func() {
		defer close(frames)
		for {
			frame, err := stream.Recv()
			if err != nil {
				cancel()
				return
			}
			select {
			case frames <- frame:
			case <-ctx.Done():
				return
			}
		}
	}()

	statsCtx, statsStop := context.WithCancel(ctx)
	defer statsStop()
	go func() {
		t := time.NewTicker(statsInterval)
		defer t.Stop()
		for {
			select {
			case <-statsCtx.Done():
				return
			case <-t.C:
				if err := sendStats(); err != nil {
					return
				}
			}
		}
	}()

	runOp := func(op *adapterv0.Operation, opCtx context.Context) {
		defer wg.Done()
		dispatched := MonoNano()
		mu.Lock()
		inFlight++
		mu.Unlock()
		defer func() {
			mu.Lock()
			inFlight--
			delete(active, op.GetOpId())
			mu.Unlock()
		}()

		if op.GetKind() != "echo" {
			mu.Lock()
			errors++
			mu.Unlock()
			sendOutcome(&adapterv0.Outcome{
				OpId: op.GetOpId(), Status: adapterv0.Status_REJECTED,
				DispatchedMonoNano: dispatched, FirstByteMonoNano: dispatched, CompletedMonoNano: MonoNano(),
				ErrorMessage: "unknown kind",
			})
			return
		}

		if dl := op.GetDeadlineMonoNano(); dl > 0 && dispatched > dl {
			mu.Lock()
			errors++
			mu.Unlock()
			sendOutcome(&adapterv0.Outcome{
				OpId: op.GetOpId(), Status: adapterv0.Status_TIMEOUT,
				DispatchedMonoNano: dispatched, FirstByteMonoNano: dispatched, CompletedMonoNano: MonoNano(),
			})
			return
		}

		firstByte := MonoNano()
		captures, _ := json.Marshal(map[string]string{
			"echo": base64.StdEncoding.EncodeToString(op.GetPayload()),
		})

		if string(op.GetPayload()) == "slow" {
			select {
			case <-opCtx.Done():
				sendOutcome(&adapterv0.Outcome{
					OpId: op.GetOpId(), Status: adapterv0.Status_CANCELLED,
					DispatchedMonoNano: dispatched, FirstByteMonoNano: firstByte, CompletedMonoNano: MonoNano(),
				})
				return
			case <-time.After(200 * time.Millisecond):
			}
		}

		select {
		case <-opCtx.Done():
			sendOutcome(&adapterv0.Outcome{
				OpId: op.GetOpId(), Status: adapterv0.Status_CANCELLED,
				DispatchedMonoNano: dispatched, FirstByteMonoNano: firstByte, CompletedMonoNano: MonoNano(),
			})
			return
		default:
		}

		completed := MonoNano()
		if dl := op.GetDeadlineMonoNano(); dl > 0 && completed > dl {
			mu.Lock()
			errors++
			mu.Unlock()
			sendOutcome(&adapterv0.Outcome{
				OpId: op.GetOpId(), Status: adapterv0.Status_TIMEOUT,
				DispatchedMonoNano: dispatched, FirstByteMonoNano: firstByte, CompletedMonoNano: completed,
			})
			return
		}

		// The payload goes out and comes back unchanged. An out-of-process
		// adapter reports bytes on the outcome; echo has no phases.
		n := int64(len(op.GetPayload()))
		sendOutcome(&adapterv0.Outcome{
			OpId: op.GetOpId(), Status: adapterv0.Status_OK,
			CapturesJson: captures, DispatchedMonoNano: dispatched,
			FirstByteMonoNano: firstByte, CompletedMonoNano: completed,
			BytesSent: n, BytesReceived: n,
		})
	}

	dispatchOne := func(op *adapterv0.Operation) {
		opCtx, opCancel := context.WithCancel(ctx)
		mu.Lock()
		active[op.GetOpId()] = activeOp{cancel: opCancel}
		credits--
		queueDepth = uint32(len(pendingOps))
		mu.Unlock()
		wg.Add(1)
		go runOp(op, opCtx)
	}

	applyCancel := func(c *adapterv0.Cancel) {
		mu.Lock()
		defer mu.Unlock()
		for id, aop := range active {
			if c.GetCancelBound() != 0 && id > c.GetCancelBound() {
				continue
			}
			if c.GetOpId() != 0 && id != c.GetOpId() {
				continue
			}
			aop.cancel()
		}
	}

	drainPending := func() {
		for {
			mu.Lock()
			if credits == 0 || len(pendingOps) == 0 {
				queueDepth = uint32(len(pendingOps))
				mu.Unlock()
				return
			}
			op := pendingOps[0]
			pendingOps = pendingOps[1:]
			mu.Unlock()
			dispatchOne(op)
		}
	}

	for frame := range frames {
		if frame == nil {
			break
		}
		switch f := frame.GetFrame().(type) {
		case *adapterv0.ExecuteFrame_Credit:
			mu.Lock()
			credits += f.Credit.GetWindowOps()
			mu.Unlock()
			_ = stream.Send(&adapterv0.OutcomeFrame{Frame: &adapterv0.OutcomeFrame_Credit{Credit: f.Credit}})
			drainPending()
		case *adapterv0.ExecuteFrame_Cancel:
			applyCancel(f.Cancel)
		case *adapterv0.ExecuteFrame_Op:
			mu.Lock()
			pendingOps = append(pendingOps, f.Op)
			queueDepth = uint32(len(pendingOps))
			mu.Unlock()
			drainPending()
		}
	}

	statsStop()
	wg.Wait()
	return nil
}

func (s *Server) Subscribe(*adapterv0.SubscribeRequest, grpc.ServerStreamingServer[adapterv0.EventFrame]) error {
	return nil
}

func (s *Server) Shutdown(context.Context, *adapterv0.ShutdownRequest) (*adapterv0.ShutdownResponse, error) {
	return &adapterv0.ShutdownResponse{}, nil
}
