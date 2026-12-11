package host

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"sync"
	"sync/atomic"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/engine/port"
	"google.golang.org/grpc"
)

// adapter is one registered built-in or sidecar and the AdapterPort for it.
type adapter struct {
	name   string
	window int
	grace  time.Duration
	clock  port.Clock

	mu           sync.Mutex
	healthy      bool
	shuttingDown bool
	builtin      port.Builtin

	managed bool
	binary  string
	args    []string
	socket  string
	cmd     *exec.Cmd
	deaths  int
	conn    *grpc.ClientConn
	client  adapterv0.AdapterClient

	stream       adapterv0.Adapter_ExecuteClient
	streamCtx    context.Context
	streamCancel context.CancelFunc
	sendCh       chan *adapterv0.ExecuteFrame
	// pending is keyed by a host-wide wire op id from opSeq. Request op ids
	// count per session and restart at 1, so two sessions sharing one
	// sidecar stream would collide on them.
	pending map[uint64]chan *adapterv0.Outcome
	opSeq   atomic.Uint64

	sem      chan struct{}
	onStarve func()
}

func newAdapter(name string, opt Options) *adapter {
	return &adapter{
		name:     name,
		window:   opt.CreditWindow,
		grace:    opt.Grace,
		clock:    opt.Clock,
		sem:      make(chan struct{}, opt.CreditWindow),
		pending:  make(map[uint64]chan *adapterv0.Outcome),
		onStarve: opt.OnCreditStarve,
	}
}

// acquire takes one credit. A full window reports starvation, then waits.
func (a *adapter) acquire(ctx context.Context) error {
	select {
	case a.sem <- struct{}{}:
		return nil
	default:
	}
	if a.onStarve != nil {
		a.onStarve()
	}
	select {
	case a.sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Credits is the unused portion of the execute window.
func (a *adapter) Credits() int {
	n := a.window - len(a.sem)
	if n < 0 {
		return 0
	}
	return n
}

// Prepare forwards to the built-in or the sidecar Prepare RPC.
// Secret values are not logged.
func (a *adapter) Prepare(ctx context.Context, secrets, config map[string]string) error {
	if a.builtin != nil {
		return a.builtin.Prepare(ctx, secrets, config)
	}
	client := a.currentClient()
	if client == nil {
		return errors.New("adapter not connected")
	}
	resp, err := client.Prepare(ctx, &adapterv0.PrepareRequest{Secrets: secrets, Config: config})
	if err != nil {
		return err
	}
	if !resp.GetReady() {
		return fmt.Errorf("prepare: %s", resp.GetErrorMessage())
	}
	return nil
}

// OpenSession forwards to the built-in or opens a sidecar session.
func (a *adapter) OpenSession(ctx context.Context, key string, attrs map[string]string) error {
	if a.builtin != nil {
		return a.builtin.OpenSession(ctx, key, attrs)
	}
	client := a.currentClient()
	if client == nil {
		return errors.New("adapter not connected")
	}
	stream, err := client.Sessions(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = stream.CloseSend() }()
	err = stream.Send(&adapterv0.SessionCommand{Command: &adapterv0.SessionCommand_Open{Open: &adapterv0.SessionOpen{
		SessionKey: key,
		Attributes: attrs,
	}}})
	if err != nil {
		return err
	}
	ev, err := stream.Recv()
	if err != nil {
		return err
	}
	if failed := ev.GetFailed(); failed != nil {
		return fmt.Errorf("session %s: %s", failed.GetSessionKey(), failed.GetErrorMessage())
	}
	if ev.GetReady() == nil {
		return errors.New("session open was not acknowledged")
	}
	return nil
}

// CloseSession forwards to the built-in or closes a sidecar session.
func (a *adapter) CloseSession(ctx context.Context, key string) error {
	if a.builtin != nil {
		return a.builtin.CloseSession(ctx, key)
	}
	client := a.currentClient()
	if client == nil {
		return errors.New("adapter not connected")
	}
	stream, err := client.Sessions(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = stream.CloseSend() }()
	err = stream.Send(&adapterv0.SessionCommand{Command: &adapterv0.SessionCommand_Close{Close: &adapterv0.SessionClose{
		SessionKey: key,
	}}})
	if err != nil {
		return err
	}
	_, err = stream.Recv()
	if err == nil || errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

// Execute runs one operation, bounding built-in concurrency by the credit
// window and matching sidecar responses by op_id.
func (a *adapter) Execute(ctx context.Context, req port.ExecuteRequest) (*adapterv0.Outcome, error) {
	ctx, cancel := applyDeadline(ctx, req.DeadlineMono, a.grace, a.clock)
	defer cancel()
	if a.builtin != nil {
		return a.executeBuiltin(ctx, req)
	}
	return a.executeSidecar(ctx, req)
}

// Stream shares the execute path. Built-ins have no separate stream RPC.
func (a *adapter) Stream(ctx context.Context, _ planv0.Opcode, req port.ExecuteRequest) (*adapterv0.Outcome, error) {
	return a.Execute(ctx, req)
}

// Teardown shuts a built-in down or sends Shutdown to a sidecar.
func (a *adapter) Teardown(ctx context.Context) error {
	if a.builtin != nil {
		return a.builtin.Shutdown(ctx)
	}
	a.closeStream()
	client := a.currentClient()
	if client == nil {
		return nil
	}
	_, err := client.Shutdown(ctx, &adapterv0.ShutdownRequest{Reason: "teardown"})
	return err
}

func (a *adapter) executeBuiltin(ctx context.Context, req port.ExecuteRequest) (*adapterv0.Outcome, error) {
	if err := ctx.Err(); err != nil {
		return outcomeFromCtx(ctx, req, a.clock), nil
	}
	if err := a.acquire(ctx); err != nil {
		return outcomeFromCtx(ctx, req, a.clock), nil
	}

	resCh := make(chan execResult, 1)
	before := monoNow(a.clock)
	var once sync.Once
	release := func() { once.Do(a.release) }
	go func() {
		defer release()
		defer func() {
			if rec := recover(); rec != nil {
				resCh <- execResult{out: &adapterv0.Outcome{
					OpId:         req.OpID,
					Status:       adapterv0.Status_ERROR,
					ErrorClass:   "panic",
					ErrorMessage: fmt.Sprint(rec),
				}}
			}
		}()
		out, err := a.builtin.Execute(ctx, req.SessionKey, operationFrom(req))
		resCh <- execResult{out: out, err: err}
	}()

	select {
	case r := <-resCh:
		rebase(r.out, before, monoNow(a.clock))
		return normalizeBuiltin(r, ctx, req, a.clock), nil
	case <-ctx.Done():
		release()
		return outcomeFromCtx(ctx, req, a.clock), nil
	}
}

type execResult struct {
	out *adapterv0.Outcome
	err error
}

func normalizeBuiltin(r execResult, ctx context.Context, req port.ExecuteRequest, clock port.Clock) *adapterv0.Outcome {
	if r.err != nil && r.out == nil {
		if ctx.Err() != nil && (errors.Is(r.err, context.Canceled) || errors.Is(r.err, context.DeadlineExceeded) || errors.Is(r.err, ctx.Err())) {
			return outcomeFromCtx(ctx, req, clock)
		}
		return stamp(&adapterv0.Outcome{
			OpId:         req.OpID,
			Status:       adapterv0.Status_ERROR,
			ErrorClass:   "error",
			ErrorMessage: r.err.Error(),
		}, req.OpID, clock)
	}
	return stamp(r.out, req.OpID, clock)
}

func (a *adapter) executeSidecar(ctx context.Context, req port.ExecuteRequest) (*adapterv0.Outcome, error) {
	if err := ctx.Err(); err != nil {
		return outcomeFromCtx(ctx, req, a.clock), nil
	}
	if !a.isHealthy() {
		return faultOutcome(req, "adapter unhealthy", a.clock), nil
	}
	if err := a.acquire(ctx); err != nil {
		return outcomeFromCtx(ctx, req, a.clock), nil
	}
	defer a.release()

	if err := a.ensureStream(ctx); err != nil {
		if ctx.Err() != nil {
			return outcomeFromCtx(ctx, req, a.clock), nil
		}
		return faultOutcome(req, err.Error(), a.clock), nil
	}

	ch := make(chan *adapterv0.Outcome, 1)
	wire := a.opSeq.Add(1)
	a.mu.Lock()
	if a.pending == nil {
		a.pending = make(map[uint64]chan *adapterv0.Outcome)
	}
	a.pending[wire] = ch
	sendCh := a.sendCh
	sctx := a.streamCtx
	a.mu.Unlock()
	if sendCh == nil || sctx == nil {
		a.dropPending(wire)
		return faultOutcome(req, "execute stream closed", a.clock), nil
	}

	op := operationFrom(req)
	op.OpId = wire // stamp puts req.OpID back on the outcome
	before := monoNow(a.clock)
	frame := &adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Op{Op: op}}
	select {
	case sendCh <- frame:
	case <-ctx.Done():
		a.dropPending(wire)
		return outcomeFromCtx(ctx, req, a.clock), nil
	case <-sctx.Done():
		a.dropPending(wire)
		return faultOutcome(req, "execute stream closed", a.clock), nil
	}

	select {
	case out := <-ch:
		return a.fromWire(out, req.OpID, before), nil
	case <-ctx.Done():
		select {
		case out := <-ch:
			return a.fromWire(out, req.OpID, before), nil
		default:
		}
		a.dropPending(wire)
		// Tell the sidecar, so it stops work nobody waits for and frees
		// its credit and connections for live operations.
		a.sendCancel(sendCh, sctx, wire)
		return outcomeFromCtx(ctx, req, a.clock), nil
	case <-sctx.Done():
		select {
		case out := <-ch:
			return a.fromWire(out, req.OpID, before), nil
		default:
		}
		a.dropPending(wire)
		return faultOutcome(req, "execute stream closed", a.clock), nil
	}
}

// sendCancel queues a Cancel frame for wire without blocking the caller
// for long: a full send queue gives up after a short wait, since the
// sidecar's own deadline backstop ends the operation anyway.
func (a *adapter) sendCancel(sendCh chan<- *adapterv0.ExecuteFrame, sctx context.Context, wire uint64) {
	frame := &adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Cancel{Cancel: &adapterv0.Cancel{OpId: wire}}}
	t := time.NewTimer(50 * time.Millisecond)
	defer t.Stop()
	select {
	case sendCh <- frame:
	case <-sctx.Done():
	case <-t.C:
	}
}

// fromWire puts the caller's op id back on an outcome that carries the wire
// id it was sent under.
func (a *adapter) fromWire(out *adapterv0.Outcome, opID uint64, before int64) *adapterv0.Outcome {
	if out != nil {
		out.OpId = opID
		rebase(out, before, monoNow(a.clock))
	}
	return stamp(out, opID, a.clock)
}

func (a *adapter) ensureStream(ctx context.Context) error {
	a.mu.Lock()
	if a.stream != nil {
		a.mu.Unlock()
		return nil
	}
	if !a.healthy || a.client == nil || a.shuttingDown {
		a.mu.Unlock()
		return errors.New("adapter unhealthy")
	}
	client := a.client
	window := a.window
	a.mu.Unlock()

	sctx, cancel := context.WithCancel(context.Background())
	type dialRes struct {
		st  adapterv0.Adapter_ExecuteClient
		err error
	}
	done := make(chan dialRes, 1)
	go func() {
		st, err := client.Execute(sctx)
		done <- dialRes{st: st, err: err}
	}()

	var st adapterv0.Adapter_ExecuteClient
	select {
	case r := <-done:
		if r.err != nil {
			cancel()
			return r.err
		}
		st = r.st
	case <-ctx.Done():
		cancel()
		return ctx.Err()
	}

	sendCh := make(chan *adapterv0.ExecuteFrame, window+32)
	a.mu.Lock()
	if a.stream != nil {
		a.mu.Unlock()
		cancel()
		return nil
	}
	if a.shuttingDown || !a.healthy {
		a.mu.Unlock()
		cancel()
		return errors.New("adapter unhealthy")
	}
	a.stream = st
	a.streamCtx = sctx
	a.streamCancel = cancel
	a.sendCh = sendCh
	if a.pending == nil {
		a.pending = make(map[uint64]chan *adapterv0.Outcome)
	}
	a.mu.Unlock()

	go a.sendLoop(sctx, st, sendCh)
	go a.recvLoop(sctx, st, sendCh)

	select {
	case sendCh <- creditFrame(window):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-sctx.Done():
		return errors.New("execute stream closed")
	}
}

func (a *adapter) sendLoop(sctx context.Context, stream adapterv0.Adapter_ExecuteClient, sendCh chan *adapterv0.ExecuteFrame) {
	for {
		select {
		case <-sctx.Done():
			return
		case fr, ok := <-sendCh:
			if !ok {
				return
			}
			if err := stream.Send(fr); err != nil {
				a.failStream(stream, err)
				return
			}
		}
	}
}

func (a *adapter) recvLoop(sctx context.Context, stream adapterv0.Adapter_ExecuteClient, sendCh chan *adapterv0.ExecuteFrame) {
	for {
		frame, err := stream.Recv()
		if err != nil {
			a.failStream(stream, err)
			return
		}
		out := frame.GetOutcome()
		if out == nil {
			continue
		}
		a.mu.Lock()
		ch := a.pending[out.GetOpId()]
		delete(a.pending, out.GetOpId())
		a.mu.Unlock()
		if ch != nil {
			select {
			case ch <- out:
			default:
			}
		}
		select {
		case sendCh <- creditFrame(1):
		case <-sctx.Done():
			return
		}
	}
}

func (a *adapter) failStream(stream adapterv0.Adapter_ExecuteClient, err error) {
	msg := "execute stream closed"
	if err != nil && !errors.Is(err, context.Canceled) {
		msg = err.Error()
	}
	a.mu.Lock()
	if a.stream != stream {
		a.mu.Unlock()
		return
	}
	pending := a.pending
	a.pending = make(map[uint64]chan *adapterv0.Outcome)
	a.stream = nil
	a.sendCh = nil
	a.streamCtx = nil
	if !a.managed {
		a.healthy = false
	}
	a.mu.Unlock()
	for id, ch := range pending {
		select {
		case ch <- &adapterv0.Outcome{
			OpId:               id,
			Status:             adapterv0.Status_ADAPTER_FAULT,
			ErrorClass:         "adapter_fault",
			ErrorMessage:       msg,
			DispatchedMonoNano: monoNow(a.clock),
			CompletedMonoNano:  monoNow(a.clock),
		}:
		default:
		}
	}
}

func (a *adapter) closeStream() {
	a.mu.Lock()
	cancel := a.streamCancel
	a.streamCancel = nil
	stream := a.stream
	a.stream = nil
	a.sendCh = nil
	a.streamCtx = nil
	pending := a.pending
	a.pending = make(map[uint64]chan *adapterv0.Outcome)
	a.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	_ = stream
	for id, ch := range pending {
		select {
		case ch <- &adapterv0.Outcome{
			OpId:               id,
			Status:             adapterv0.Status_ADAPTER_FAULT,
			ErrorClass:         "adapter_fault",
			ErrorMessage:       "stream closed",
			DispatchedMonoNano: monoNow(a.clock),
			CompletedMonoNano:  monoNow(a.clock),
		}:
		default:
		}
	}
}

func (a *adapter) supervise(cmd *exec.Cmd) {
	_ = cmd.Wait()
	a.mu.Lock()
	if a.shuttingDown || a.cmd != cmd {
		a.mu.Unlock()
		return
	}
	a.deaths++
	n := a.deaths
	a.healthy = false
	a.mu.Unlock()
	a.closeStream()
	if n >= 2 {
		return
	}
	if err := a.restart(); err != nil {
		a.mu.Lock()
		a.healthy = false
		a.mu.Unlock()
	}
}

func (a *adapter) restart() error {
	a.mu.Lock()
	if a.shuttingDown {
		a.mu.Unlock()
		return errors.New("shutting down")
	}
	binary := a.binary
	args := append([]string{}, a.args...)
	socket := a.socket
	old := a.conn
	a.conn = nil
	a.client = nil
	a.mu.Unlock()
	if old != nil {
		_ = old.Close()
	}
	_ = removeSocket(socket)

	cmd := exec.Command(binary, args...)
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	if err := cmd.Start(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), socketWait)
	defer cancel()
	if err := waitSocket(ctx, socket); err != nil {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		return err
	}
	conn, client, err := dialDescribeRetry(ctx, socket)
	if err != nil {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		return err
	}
	a.mu.Lock()
	if a.shuttingDown {
		a.mu.Unlock()
		_ = conn.Close()
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
		return errors.New("shutting down")
	}
	a.conn = conn
	a.client = client
	a.cmd = cmd
	a.healthy = true
	a.mu.Unlock()
	go a.supervise(cmd)
	return nil
}

func (a *adapter) shutdown(ctx context.Context) error {
	a.mu.Lock()
	a.shuttingDown = true
	a.healthy = false
	b := a.builtin
	cmd := a.cmd
	conn := a.conn
	client := a.client
	a.conn = nil
	a.client = nil
	a.mu.Unlock()
	a.closeStream()

	var errs []error
	if b != nil {
		if err := b.Shutdown(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if client != nil {
		cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		_, _ = client.Shutdown(cctx, &adapterv0.ShutdownRequest{Reason: "host shutdown"})
		cancel()
	}
	if cmd != nil && cmd.Process != nil {
		_ = cmd.Process.Kill()
	}
	if conn != nil {
		_ = conn.Close()
	}
	return errors.Join(errs...)
}

func (a *adapter) currentClient() adapterv0.AdapterClient {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.client
}

func (a *adapter) isHealthy() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.healthy && !a.shuttingDown
}

func (a *adapter) release() {
	select {
	case <-a.sem:
	default:
	}
}

func (a *adapter) dropPending(id uint64) {
	a.mu.Lock()
	delete(a.pending, id)
	a.mu.Unlock()
}

func creditFrame(window int) *adapterv0.ExecuteFrame {
	if window < 0 {
		window = 0
	}
	return &adapterv0.ExecuteFrame{Frame: &adapterv0.ExecuteFrame_Credit{Credit: &adapterv0.Credit{WindowOps: uint32(window)}}}
}
