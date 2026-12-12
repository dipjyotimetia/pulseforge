package adaptersdk

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// statsInterval is how often an Execute stream reports AdapterStats; a
// variable only so tests can shorten it.
var statsInterval = time.Second

// shutdownGrace bounds how long Serve waits for RPCs in flight once its
// context ends. Execute streams end as soon as the context does; this is
// the backstop for handlers that ignore their context.
const shutdownGrace = 5 * time.Second

// Handler implements one adapter operation at a time.
// Stream framing, credits, and cancellation stay inside Serve.
type Handler interface {
	Describe(context.Context) (*adapterv0.AdapterDescriptor, error)
	Validate(context.Context, *adapterv0.ValidateRequest) (*adapterv0.ValidateResponse, error)
	Prepare(context.Context, *adapterv0.PrepareRequest) (*adapterv0.PrepareResponse, error)
	Execute(context.Context, *adapterv0.Operation) (*adapterv0.Outcome, error)
	Shutdown(context.Context, *adapterv0.ShutdownRequest) (*adapterv0.ShutdownResponse, error)
}

// Subscriber is implemented by a Handler with Subscribe-shaped kinds (such
// as a Kafka consume). Serve routes the Subscribe RPC to it; without it,
// Subscribe answers Unimplemented.
type Subscriber interface {
	Subscribe(*adapterv0.SubscribeRequest, grpc.ServerStreamingServer[adapterv0.EventFrame]) error
}

// NewServer returns h as an adapter.v0 server, for a host that registers it
// on a grpc.Server of its own instead of calling Serve. It runs the same
// Execute loop as Serve, but its streams end only when their client or the
// grpc.Server ends them, and Handler.Shutdown runs only on the Shutdown RPC.
func NewServer(h Handler) adapterv0.AdapterServer {
	return &adapterSvc{h: h}
}

// Serve registers an adapter.v0 server on lis and blocks until ctx is
// cancelled or lis is closed. Cancelling ctx ends open Execute streams and
// cancels their operations; RPCs still running after a short grace are cut
// off. Handler.Shutdown is called once before Serve returns.
func Serve(ctx context.Context, lis net.Listener, h Handler) error {
	if ctx == nil {
		return errors.New("nil context")
	}
	if lis == nil {
		return errors.New("nil listener")
	}
	if h == nil {
		return errors.New("nil handler")
	}

	gs := grpc.NewServer()
	adapterv0.RegisterAdapterServer(gs, &adapterSvc{h: h, life: ctx.Done()})

	errCh := make(chan error, 1)
	go func() {
		errCh <- gs.Serve(lis)
	}()

	var serveErr error
	select {
	case <-ctx.Done():
		force := time.AfterFunc(shutdownGrace, gs.Stop)
		gs.GracefulStop()
		force.Stop()
		<-errCh
		serveErr = ctx.Err()
	case serveErr = <-errCh:
		gs.Stop()
	}

	// ctx may already be done; Shutdown still gets to run.
	_, shutErr := h.Shutdown(context.WithoutCancel(ctx), &adapterv0.ShutdownRequest{})
	if serveErr != nil && shutErr != nil {
		return fmt.Errorf("%w; shutdown: %w", serveErr, shutErr)
	}
	if serveErr != nil {
		return serveErr
	}
	return shutErr
}

type adapterSvc struct {
	adapterv0.UnimplementedAdapterServer
	h Handler
	// life closes when Serve's context ends; nil (never) for NewServer.
	life <-chan struct{}
}

func (a *adapterSvc) Describe(ctx context.Context, _ *adapterv0.DescribeRequest) (*adapterv0.AdapterDescriptor, error) {
	return a.h.Describe(ctx)
}

func (a *adapterSvc) Validate(ctx context.Context, req *adapterv0.ValidateRequest) (*adapterv0.ValidateResponse, error) {
	return a.h.Validate(ctx, req)
}

func (a *adapterSvc) Prepare(ctx context.Context, req *adapterv0.PrepareRequest) (*adapterv0.PrepareResponse, error) {
	return a.h.Prepare(ctx, req)
}

func (a *adapterSvc) Shutdown(ctx context.Context, req *adapterv0.ShutdownRequest) (*adapterv0.ShutdownResponse, error) {
	return a.h.Shutdown(ctx, req)
}

func (a *adapterSvc) Subscribe(req *adapterv0.SubscribeRequest, stream grpc.ServerStreamingServer[adapterv0.EventFrame]) error {
	if sub, ok := a.h.(Subscriber); ok {
		return sub.Subscribe(req, stream)
	}
	return status.Error(codes.Unimplemented, "subscribe is not implemented")
}

func (a *adapterSvc) Sessions(stream grpc.BidiStreamingServer[adapterv0.SessionCommand, adapterv0.SessionEvent]) error {
	for {
		cmd, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		switch c := cmd.GetCommand().(type) {
		case *adapterv0.SessionCommand_Open:
			key := ""
			if c.Open != nil {
				key = c.Open.GetSessionKey()
			}
			if err := stream.Send(&adapterv0.SessionEvent{Event: &adapterv0.SessionEvent_Ready{
				Ready: &adapterv0.SessionReady{SessionKey: key},
			}}); err != nil {
				return err
			}
		case *adapterv0.SessionCommand_Ping:
			if err := stream.Send(&adapterv0.SessionEvent{Event: &adapterv0.SessionEvent_Pong{
				Pong: &adapterv0.SessionPong{MonoNano: MonoNano()},
			}}); err != nil {
				return err
			}
		case *adapterv0.SessionCommand_Close:
			return nil
		}
	}
}

func (a *adapterSvc) Execute(stream grpc.BidiStreamingServer[adapterv0.ExecuteFrame, adapterv0.OutcomeFrame]) error {
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()

	st := &execLoop{
		ctx:    ctx,
		h:      a.h,
		stream: stream,
		active: make(map[uint64]context.CancelFunc),
	}

	frames := make(chan *adapterv0.ExecuteFrame, 64)
	var recvErr error
	go func() {
		defer close(frames)
		for {
			frame, err := stream.Recv()
			if err != nil {
				if !errors.Is(err, io.EOF) {
					recvErr = err
				}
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

	// The stats sender is joined before Execute returns: grpc-go forbids
	// Send once the handler has returned.
	var statsWG sync.WaitGroup
	statsCtx, statsStop := context.WithCancel(ctx)
	defer statsStop()
	statsWG.Go(func() {
		t := time.NewTicker(statsInterval)
		defer t.Stop()
		for {
			select {
			case <-statsCtx.Done():
				return
			case <-t.C:
				if err := st.sendStats(); err != nil {
					return
				}
			}
		}
	})

	var sendErr error
	stopping := false
loop:
	for {
		var frame *adapterv0.ExecuteFrame
		select {
		case f, ok := <-frames:
			if !ok {
				break loop
			}
			frame = f
		case <-a.life:
			// Serve is stopping: end the stream and cancel its ops
			// rather than wait for the host to close it.
			stopping = true
			cancel()
			break loop
		}
		if frame == nil {
			continue
		}
		switch f := frame.GetFrame().(type) {
		case *adapterv0.ExecuteFrame_Credit:
			sendErr = st.addCredit(f.Credit)
		case *adapterv0.ExecuteFrame_Cancel:
			st.applyCancel(f.Cancel)
		case *adapterv0.ExecuteFrame_Op:
			st.enqueue(f.Op)
		}
		if sendErr != nil {
			cancel()
			break loop
		}
	}
	statsStop()
	st.wg.Wait()
	statsWG.Wait()
	if stopping {
		// The reader may still be running, so recvErr is not read here.
		return status.Error(codes.Unavailable, "adapter is shutting down")
	}
	if sendErr != nil {
		// The reader may still be running, so recvErr is not read here.
		return fmt.Errorf("sdk: send credit ack: %w", sendErr)
	}
	return recvErr
}

type execLoop struct {
	ctx    context.Context
	h      Handler
	stream grpc.BidiStreamingServer[adapterv0.ExecuteFrame, adapterv0.OutcomeFrame]

	sendMu sync.Mutex

	mu      sync.Mutex
	credits uint32
	// refund counts queued ops answered CANCELLED by applyCancel. They
	// never took a credit, but the host returns one credit for every
	// outcome, so the next refund credits received are absorbed.
	refund     uint32
	inFlight   uint32
	queueDepth uint32
	errors     uint64
	active     map[uint64]context.CancelFunc
	pending    []*adapterv0.Operation
	wg         sync.WaitGroup
}

func (st *execLoop) send(frame *adapterv0.OutcomeFrame) error {
	st.sendMu.Lock()
	defer st.sendMu.Unlock()
	return st.stream.Send(frame)
}

func (st *execLoop) sendStats() error {
	st.mu.Lock()
	stats := &adapterv0.AdapterStats{
		QueueDepth: st.queueDepth,
		InFlight:   st.inFlight,
		Errors:     st.errors,
	}
	st.mu.Unlock()
	return st.send(&adapterv0.OutcomeFrame{Frame: &adapterv0.OutcomeFrame_Stats{Stats: stats}})
}

func (st *execLoop) addCredit(c *adapterv0.Credit) error {
	st.mu.Lock()
	if c != nil {
		n := c.GetWindowOps()
		k := min(n, st.refund)
		st.refund -= k
		st.credits += n - k
	}
	st.mu.Unlock()
	if err := st.send(&adapterv0.OutcomeFrame{Frame: &adapterv0.OutcomeFrame_Credit{Credit: c}}); err != nil {
		return err
	}
	st.drain()
	return nil
}

func (st *execLoop) enqueue(op *adapterv0.Operation) {
	if op == nil {
		return
	}
	st.mu.Lock()
	st.pending = append(st.pending, op)
	st.queueDepth = uint32(len(st.pending))
	st.mu.Unlock()
	st.drain()
}

func (st *execLoop) drain() {
	for {
		st.mu.Lock()
		if st.credits == 0 || len(st.pending) == 0 {
			st.queueDepth = uint32(len(st.pending))
			st.mu.Unlock()
			return
		}
		op := st.pending[0]
		st.pending = st.pending[1:]
		st.credits--
		st.queueDepth = uint32(len(st.pending))
		opCtx, opCancel := opContext(st.ctx, op.GetDeadlineMonoNano())
		st.active[op.GetOpId()] = opCancel
		st.inFlight++
		st.mu.Unlock()

		st.wg.Go(func() { st.run(op, opCtx, opCancel) })
	}
}

func (st *execLoop) run(op *adapterv0.Operation, opCtx context.Context, opCancel context.CancelFunc) {
	dispatched := MonoNano()
	var outcome *adapterv0.Outcome
	if PastDeadline(op.GetDeadlineMonoNano()) {
		// It waited for credit past its deadline: answer without running.
		outcome = materialize(op, dispatched, dispatched, nil, context.DeadlineExceeded)
	} else {
		out, err := st.h.Execute(opCtx, op)
		completed := max(MonoNano(), dispatched)
		outcome = materialize(op, dispatched, completed, out, err)
	}

	st.mu.Lock()
	delete(st.active, op.GetOpId())
	if st.inFlight > 0 {
		st.inFlight--
	}
	if outcome.GetStatus() != adapterv0.Status_OK {
		st.errors++
	}
	st.mu.Unlock()
	opCancel()
	_ = st.send(&adapterv0.OutcomeFrame{Frame: &adapterv0.OutcomeFrame_Outcome{Outcome: outcome}})
}

func (st *execLoop) applyCancel(c *adapterv0.Cancel) {
	if c == nil {
		return
	}
	st.mu.Lock()
	for id, cancel := range st.active {
		if matchCancel(id, c) {
			cancel()
		}
	}
	kept := make([]*adapterv0.Operation, 0, len(st.pending))
	var dropped []*adapterv0.Operation
	for _, op := range st.pending {
		if matchCancel(op.GetOpId(), c) {
			dropped = append(dropped, op)
			continue
		}
		kept = append(kept, op)
	}
	st.pending = kept
	st.queueDepth = uint32(len(st.pending))
	st.refund += uint32(len(dropped))
	st.mu.Unlock()

	for _, op := range dropped {
		now := MonoNano()
		outcome := materialize(op, now, now, nil, context.Canceled)
		st.mu.Lock()
		st.errors++
		st.mu.Unlock()
		_ = st.send(&adapterv0.OutcomeFrame{Frame: &adapterv0.OutcomeFrame_Outcome{Outcome: outcome}})
	}
}

// matchCancel reports whether id is targeted by a cancel frame.
// A non-zero op_id matches that operation. When op_id is zero and
// cancel_bound is non-zero, every id at or below the bound matches.
func matchCancel(id uint64, c *adapterv0.Cancel) bool {
	if c.GetOpId() != 0 {
		return id == c.GetOpId()
	}
	if c.GetCancelBound() != 0 {
		return id <= c.GetCancelBound()
	}
	return false
}

// materialize turns a handler result into an outcome. A nil outcome with a
// nil error becomes ERROR. context.Canceled becomes CANCELLED and
// context.DeadlineExceeded becomes TIMEOUT, whatever status the handler
// set. Any other status the handler set is kept, and zero phase stamps
// are filled in.
func materialize(op *adapterv0.Operation, dispatched, completed int64, out *adapterv0.Outcome, err error) *adapterv0.Outcome {
	forced := adapterv0.Status_OK
	switch {
	case errors.Is(err, context.Canceled):
		forced = adapterv0.Status_CANCELLED
	case errors.Is(err, context.DeadlineExceeded):
		forced = adapterv0.Status_TIMEOUT
	}
	if out == nil {
		out = &adapterv0.Outcome{OpId: op.GetOpId(), Status: adapterv0.Status_ERROR}
		if forced != adapterv0.Status_OK {
			out.Status = forced
		}
		if err != nil {
			out.ErrorMessage = err.Error()
		} else {
			out.ErrorMessage = "nil outcome"
		}
	} else {
		if out.OpId == 0 {
			out.OpId = op.GetOpId()
		}
		if forced != adapterv0.Status_OK {
			out.Status = forced
		}
		if err != nil && out.ErrorMessage == "" {
			out.ErrorMessage = err.Error()
		}
	}
	if out.DispatchedMonoNano == 0 {
		out.DispatchedMonoNano = dispatched
	}
	if out.CompletedMonoNano == 0 {
		out.CompletedMonoNano = completed
	}
	if out.FirstByteMonoNano == 0 {
		first := out.DispatchedMonoNano
		if out.CompletedMonoNano != 0 && (first == 0 || first > out.CompletedMonoNano) {
			first = out.CompletedMonoNano
		}
		out.FirstByteMonoNano = first
	}
	return out
}

// DeadlineGrace is added to an operation's deadline before the SDK cancels
// it on its own; the host cancels on time and sends a Cancel frame, so this
// is only the backstop for a lost frame or a host that went away. An
// adapter on the SDK advertises it as its deadline_grace_nano limit.
const DeadlineGrace = time.Second

// unixDeadlineFloor separates wall-clock deadlines (Unix nanoseconds, what
// the engine sends) from small monotonic offsets some tests use, which
// carry no meaning in this process.
const unixDeadlineFloor = int64(1_000_000_000_000_000_000)

// PastDeadline reports whether an operation's deadline (Unix nanoseconds,
// as the host sends it) has passed. Zero, and small values that are not
// wall-clock times, never pass.
func PastDeadline(deadlineUnixNano int64) bool {
	return deadlineUnixNano >= unixDeadlineFloor && time.Now().UnixNano() > deadlineUnixNano
}

// opContext is the context an operation runs under: cancelled by a Cancel
// frame, the stream ending, or its deadline plus DeadlineGrace.
func opContext(parent context.Context, deadlineUnixNano int64) (context.Context, context.CancelFunc) {
	if deadlineUnixNano < unixDeadlineFloor {
		return context.WithCancel(parent)
	}
	return context.WithDeadline(parent, time.Unix(0, deadlineUnixNano).Add(DeadlineGrace))
}
