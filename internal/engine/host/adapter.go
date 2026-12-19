package host

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/opmeta"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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
	// inline runs the built-in on the caller's goroutine with no credit
	// (RegisterInline).
	inline bool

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
	onResume func()
	onStarve func()

	// orphans counts built-in calls whose caller gave up (its context
	// ended) while the adapter goroutine still runs. Each keeps its
	// credit until it returns.
	orphans atomic.Int64

	// prepared is the last successful sidecar Prepare and sessions the
	// open sidecar sessions, replayed into a restarted sidecar before it
	// takes work again.
	prepared *prepareCall
	sessions map[string]map[string]string
	// shapes maps a sidecar's kinds to their interaction shapes, from the
	// Describe made when the current connection was dialled (Dial, Spawn
	// or a restart). A restarted sidecar may be a different build, so
	// restart replaces them with its own.
	shapes map[string]string
	// stderr keeps the tail of the sidecar's stderr and forwards a
	// bounded amount of it.
	stderr *tailWriter

	// life is cancelled by shutdown. Background work the adapter starts on
	// its own (restarting a sidecar, replaying its state) derives from it.
	life     context.Context
	stopLife context.CancelFunc
	// supervisors tracks the goroutines that wait on sidecar processes.
	supervisors sync.WaitGroup
	// env is a spawned sidecar's environment (nil: inherited).
	env []string
}

type prepareCall struct {
	secrets, config map[string]string
}

func newAdapter(name string, opt Options) *adapter {
	life, stop := context.WithCancel(context.Background())
	return &adapter{
		life:     life,
		stopLife: stop,
		name:     name,
		window:   opt.CreditWindow,
		grace:    opt.Grace,
		clock:    opt.Clock,
		sem:      make(chan struct{}, opt.CreditWindow),
		pending:  make(map[uint64]chan *adapterv0.Outcome),
		onResume: opt.OnCreditResume,
		onStarve: opt.OnCreditStarve,
		stderr:   newTailWriter(name, opt.AdapterLog),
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
	if a.onResume != nil {
		defer a.onResume()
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
// Secret values are not logged. A sidecar's last successful Prepare is
// kept (in memory only) to replay into it after a restart.
func (a *adapter) Prepare(ctx context.Context, secrets, config map[string]string) error {
	if a.builtin != nil {
		return a.builtin.Prepare(ctx, secrets, config)
	}
	client := a.currentClient()
	if client == nil {
		return ErrNotConnected
	}
	if err := prepareClient(ctx, client, secrets, config); err != nil {
		return err
	}
	a.mu.Lock()
	a.prepared = &prepareCall{secrets: copyStrings(secrets), config: copyStrings(config)}
	a.mu.Unlock()
	return nil
}

func prepareClient(ctx context.Context, client adapterv0.AdapterClient, secrets, config map[string]string) error {
	resp, err := client.Prepare(ctx, &adapterv0.PrepareRequest{Secrets: secrets, Config: config})
	if err != nil {
		return err
	}
	if !resp.GetReady() {
		return fmt.Errorf("prepare: %s", resp.GetErrorMessage())
	}
	return nil
}

func copyStrings(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	maps.Copy(out, in)
	return out
}

// OpenSession forwards to the built-in or opens a sidecar session. Open
// sidecar sessions are kept to reopen after a restart.
func (a *adapter) OpenSession(ctx context.Context, key string, attrs map[string]string) error {
	if a.builtin != nil {
		return a.builtin.OpenSession(ctx, key, attrs)
	}
	client := a.currentClient()
	if client == nil {
		return ErrNotConnected
	}
	if err := openSessionClient(ctx, client, key, attrs); err != nil {
		return err
	}
	a.mu.Lock()
	if a.sessions == nil {
		a.sessions = map[string]map[string]string{}
	}
	a.sessions[key] = copyStrings(attrs)
	a.mu.Unlock()
	return nil
}

func openSessionClient(ctx context.Context, client adapterv0.AdapterClient, key string, attrs map[string]string) error {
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
	a.mu.Lock()
	delete(a.sessions, key)
	a.mu.Unlock()
	client := a.currentClient()
	if client == nil {
		return ErrNotConnected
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
		if req.IdempotencyKey != "" {
			ctx = opmeta.WithIdempotencyKey(ctx, req.IdempotencyKey)
		}
		if a.inline {
			return a.executeInline(ctx, req), nil
		}
		return a.executeBuiltin(ctx, req)
	}
	return a.executeSidecar(ctx, req)
}

// executeInline runs a trusted built-in on the caller's goroutine
// (RegisterInline): no credit, no goroutine, no channel. A panic is
// still an error outcome, not a crash of the run.
func (a *adapter) executeInline(ctx context.Context, req port.ExecuteRequest) (out *adapterv0.Outcome) {
	if err := ctx.Err(); err != nil {
		return outcomeFromCtx(ctx, req, a.clock)
	}
	before := monoNow(a.clock)
	defer func() {
		if rec := recover(); rec != nil {
			out = stamp(&adapterv0.Outcome{
				OpId:         req.OpID,
				Status:       adapterv0.Status_ERROR,
				ErrorClass:   "panic",
				ErrorMessage: fmt.Sprint(rec),
			}, req.OpID, a.clock)
		}
	}()
	res, err := a.builtin.Execute(ctx, req.SessionKey, operationFrom(req))
	rebase(res, before, monoNow(a.clock))
	return normalizeBuiltin(execResult{out: res, err: err}, ctx, req, a.clock, before)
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
	// state: 0 running, 1 returned, 2 abandoned by the caller.
	var state atomic.Int32
	go func() {
		defer func() {
			// The credit is held until the adapter really returns, so
			// an adapter that ignores its context cannot run more calls
			// than the window allows.
			a.release()
			if !state.CompareAndSwap(0, 1) {
				a.orphans.Add(-1)
			}
		}()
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
		return normalizeBuiltin(r, ctx, req, a.clock, before), nil
	case <-ctx.Done():
		if state.CompareAndSwap(0, 2) {
			a.orphans.Add(1)
		}
		return outcomeFromCtxAt(ctx, req, a.clock, before), nil
	}
}

// Orphans is the number of built-in calls still running after their caller
// gave up on them. Each still holds a credit.
func (a *adapter) Orphans() int64 { return a.orphans.Load() }

type execResult struct {
	out *adapterv0.Outcome
	err error
}

func normalizeBuiltin(r execResult, ctx context.Context, req port.ExecuteRequest, clock port.Clock, dispatched int64) *adapterv0.Outcome {
	if r.err != nil && r.out == nil {
		if ctx.Err() != nil && (errors.Is(r.err, context.Canceled) || errors.Is(r.err, context.DeadlineExceeded) || errors.Is(r.err, ctx.Err())) {
			return outcomeFromCtxAt(ctx, req, clock, dispatched)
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
	if a.shapeOf(req.Kind) == "Subscribe" {
		return a.executeSubscribe(ctx, req), nil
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
		return outcomeFromCtxAt(ctx, req, a.clock, before), nil
	case <-sctx.Done():
		select {
		case out := <-ch:
			return a.fromWire(out, req.OpID, before), nil
		default:
		}
		a.dropPending(wire)
		return faultOutcomeAt(req, "execute stream closed", a.clock, before), nil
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

	// The stream outlives the op that opened it; shutdown ends it via life.
	sctx, cancel := context.WithCancel(a.life)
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
	// Queue the opening credit before the stream is published. The buffer
	// is fresh and empty, so this cannot block, and it cannot be lost to the
	// op's deadline: an installed stream always carries its window.
	sendCh <- creditFrame(window)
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
	return ctx.Err()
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
	cancel := a.streamCancel
	a.streamCancel = nil
	a.stream = nil
	a.sendCh = nil
	a.streamCtx = nil
	if !a.managed {
		a.healthy = false
	}
	a.mu.Unlock()
	a.failPending(pending, msg)
	// Cancelled after the waiters have their outcomes, so they report msg
	// rather than a bare stream close. This also ends the other loop and
	// releases the gRPC stream.
	if cancel != nil {
		cancel()
	}
}

// failPending gives every waiter in pending an adapter fault carrying msg.
func (a *adapter) failPending(pending map[uint64]chan *adapterv0.Outcome, msg string) {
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
	a.stream = nil
	a.sendCh = nil
	a.streamCtx = nil
	pending := a.pending
	a.pending = make(map[uint64]chan *adapterv0.Outcome)
	a.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	a.failPending(pending, "stream closed")
}

// goSupervise watches cmd on a goroutine that shutdown waits for.
func (a *adapter) goSupervise(cmd *exec.Cmd) {
	a.supervisors.Go(func() { a.supervise(cmd) })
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
		return errShuttingDown
	}
	binary := a.binary
	args := append([]string{}, a.args...)
	env := a.env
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
	cmd.Env = env
	cmd.Stdout = io.Discard
	cmd.Stderr = a.stderrWriter()
	cmd.WaitDelay = pipeWaitDelay
	if err := cmd.Start(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(a.life, socketWait)
	defer cancel()
	if err := waitSocket(ctx, socket); err != nil {
		killWait(cmd)
		return err
	}
	conn, client, shapes, err := dialDescribeRetry(ctx, socket)
	if err != nil {
		killWait(cmd)
		return err
	}
	// The new process knows nothing of the run: replay the plan's Prepare
	// and reopen live sessions before it is marked healthy, so no op
	// reaches an unconfigured adapter (an in-memory default, no TLS).
	if err := a.replay(a.life, client); err != nil {
		_ = conn.Close()
		killWait(cmd)
		return fmt.Errorf("adapter %s restart: %w", a.name, err)
	}
	a.mu.Lock()
	if a.shuttingDown {
		a.mu.Unlock()
		_ = conn.Close()
		killWait(cmd)
		return errShuttingDown
	}
	a.conn = conn
	a.client = client
	a.shapes = shapes
	a.cmd = cmd
	a.healthy = true
	a.mu.Unlock()
	a.goSupervise(cmd)
	return nil
}

// replay sends the last Prepare and reopens the open sessions.
func (a *adapter) replay(ctx context.Context, client adapterv0.AdapterClient) error {
	a.mu.Lock()
	prep := a.prepared
	sessions := make(map[string]map[string]string, len(a.sessions))
	maps.Copy(sessions, a.sessions)
	a.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, replayTimeout)
	defer cancel()
	if prep != nil {
		if err := prepareClient(ctx, client, prep.secrets, prep.config); err != nil {
			return fmt.Errorf("replay prepare: %w", err)
		}
	}
	for key, attrs := range sessions {
		if err := openSessionClient(ctx, client, key, attrs); err != nil {
			return fmt.Errorf("reopen session %s: %w", key, err)
		}
	}
	return nil
}

// errShuttingDown stops a restart that raced with shutdown.
var errShuttingDown = errors.New("shutting down")

// replayTimeout bounds the Prepare and session replay after a restart.
const replayTimeout = 30 * time.Second

// stderrWriter is where a sidecar's stderr goes: a bounded tail kept for
// errors, and a bounded copy forwarded to the host's log.
func (a *adapter) stderrWriter() io.Writer {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.stderr == nil {
		a.stderr = newTailWriter(a.name, nil)
	}
	return a.stderr
}

// StderrTail returns the last lines the sidecar wrote to stderr.
func (a *adapter) StderrTail() string {
	a.mu.Lock()
	w := a.stderr
	a.mu.Unlock()
	if w == nil {
		return ""
	}
	return w.Tail()
}

const (
	stderrTail    = 16 << 10
	stderrForward = 64 << 10
)

// tailWriter keeps the last stderrTail bytes written and forwards the first
// stderrForward bytes, prefixed with the adapter name, to out; past that
// it notes once that output was cut.
type tailWriter struct {
	name string
	out  io.Writer

	mu        sync.Mutex
	buf       []byte
	forwarded int
	cut       bool
}

func newTailWriter(name string, out io.Writer) *tailWriter {
	return &tailWriter{name: name, out: out}
}

func (w *tailWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.buf = append(w.buf, p...)
	if len(w.buf) > stderrTail {
		w.buf = append([]byte(nil), w.buf[len(w.buf)-stderrTail:]...)
	}
	if w.out != nil {
		if room := stderrForward - w.forwarded; room > 0 {
			chunk := p
			if len(chunk) > room {
				chunk = chunk[:room]
			}
			for _, line := range bytes.SplitAfter(chunk, []byte("\n")) {
				if len(line) > 0 {
					_, _ = fmt.Fprintf(w.out, "adapter %s: %s", w.name, line)
				}
			}
			if !bytes.HasSuffix(chunk, []byte("\n")) {
				_, _ = io.WriteString(w.out, "\n")
			}
			w.forwarded += len(chunk)
		} else if !w.cut {
			w.cut = true
			_, _ = fmt.Fprintf(w.out, "adapter %s: further stderr output not shown\n", w.name)
		}
	}
	return len(p), nil
}

// Tail returns the kept bytes.
func (w *tailWriter) Tail() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return string(w.buf)
}

// shapeOf returns the interaction shape a sidecar declares for kind, from
// the Describe made when it was dialled. Unknown kinds read as "". It makes
// no RPC: a Describe per op would put one round trip on every first op of
// a burst, and a failed one could not be told from an unknown kind.
func (a *adapter) shapeOf(kind string) string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.shapes[kind]
}

// subscribePayload is a Subscribe-shaped op: read count events (default 1)
// from channel ("<adapter>:<topic>" unless set) whose payload contains
// match. The whole payload goes to the sidecar as filter_json.
type subscribePayload struct {
	Channel string `json:"channel"`
	Topic   string `json:"topic"`
	Count   int    `json:"count"`
	Match   string `json:"match"`
}

// defaultSubscribeWait bounds a subscribe op whose step set no timeout.
const defaultSubscribeWait = 30 * time.Second

// executeSubscribe runs a Subscribe-shaped kind (kafka consume) over the
// Subscribe RPC. Its captures are the first event's JSON fields plus
// "messages" (every event) and "count".
func (a *adapter) executeSubscribe(ctx context.Context, req port.ExecuteRequest) *adapterv0.Outcome {
	var p subscribePayload
	if err := json.Unmarshal(req.Payload, &p); err != nil {
		return stamp(&adapterv0.Outcome{OpId: req.OpID, Status: adapterv0.Status_REJECTED, ErrorClass: "rejected", ErrorMessage: "invalid payload"}, req.OpID, a.clock)
	}
	channel := strings.TrimSpace(p.Channel)
	if channel == "" {
		if strings.TrimSpace(p.Topic) == "" {
			return stamp(&adapterv0.Outcome{OpId: req.OpID, Status: adapterv0.Status_REJECTED, ErrorClass: "rejected", ErrorMessage: "topic or channel required"}, req.OpID, a.clock)
		}
		channel = a.name + ":" + strings.TrimSpace(p.Topic)
	}
	want := p.Count
	if want <= 0 {
		want = 1
	}
	if err := a.acquire(ctx); err != nil {
		return outcomeFromCtx(ctx, req, a.clock)
	}
	defer a.release()
	client := a.currentClient()
	if client == nil {
		return faultOutcome(req, "adapter not connected", a.clock)
	}
	if _, has := ctx.Deadline(); !has {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultSubscribeWait)
		defer cancel()
	}
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	before := monoNow(a.clock)
	stream, err := client.Subscribe(sctx, &adapterv0.SubscribeRequest{
		SubscriptionId:   req.OpID,
		Channel:          channel,
		FilterJson:       req.Payload,
		DeadlineMonoNano: req.DeadlineMono,
	})
	if err != nil {
		if ctx.Err() != nil {
			return outcomeFromCtxAt(ctx, req, a.clock, before)
		}
		return faultOutcomeAt(req, err.Error(), a.clock, before)
	}
	var (
		events [][]byte
		first  int64
	)
	for len(events) < want {
		ev, err := stream.Recv()
		if err != nil {
			if ctx.Err() != nil || subscribeHitDeadline(ctx, err) {
				return timeoutOutcomeAt(ctx, req, a.clock, before)
			}
			msg := "subscription ended"
			if !errors.Is(err, io.EOF) {
				msg = err.Error()
			}
			return stamp(&adapterv0.Outcome{
				OpId: req.OpID, Status: adapterv0.Status_ERROR, ErrorClass: "subscribe",
				ErrorMessage:       fmt.Sprintf("%s after %d of %d events", msg, len(events), want),
				DispatchedMonoNano: before, CompletedMonoNano: monoNow(a.clock),
			}, req.OpID, a.clock)
		}
		if p.Match != "" && !bytes.Contains(ev.GetPayload(), []byte(p.Match)) {
			continue
		}
		if first == 0 {
			first = monoNow(a.clock)
		}
		events = append(events, ev.GetPayload())
	}
	return stamp(&adapterv0.Outcome{
		OpId:               req.OpID,
		Status:             adapterv0.Status_OK,
		CapturesJson:       eventCaptures(events),
		DispatchedMonoNano: before,
		FirstByteMonoNano:  first,
		CompletedMonoNano:  monoNow(a.clock),
	}, req.OpID, a.clock)
}

// subscribeHitDeadline reports whether a subscription ended because the op's
// deadline arrived. The sidecar's stream context carries the same deadline
// and can end the stream (EOF or DeadlineExceeded) a moment before ours
// fires, so an end within subscribeDeadlineSlack of the deadline is a timeout,
// not an adapter error.
func subscribeHitDeadline(ctx context.Context, err error) bool {
	if status.Code(err) == codes.DeadlineExceeded {
		return true
	}
	dl, ok := ctx.Deadline()
	return ok && time.Until(dl) <= subscribeDeadlineSlack
}

const subscribeDeadlineSlack = 100 * time.Millisecond

// timeoutOutcomeAt is a TIMEOUT outcome for an op dispatched at before,
// whether or not ctx has expired yet.
func timeoutOutcomeAt(ctx context.Context, req port.ExecuteRequest, clock port.Clock, before int64) *adapterv0.Outcome {
	if ctx.Err() != nil {
		return outcomeFromCtxAt(ctx, req, clock, before)
	}
	out := outcomeFromCtxAt(ctx, req, clock, before)
	out.Status = adapterv0.Status_TIMEOUT
	out.ErrorClass = "timeout"
	out.ErrorMessage = context.DeadlineExceeded.Error()
	return out
}

func eventCaptures(events [][]byte) []byte {
	out := map[string]any{}
	if len(events) > 0 {
		_ = json.Unmarshal(events[0], &out)
		if out == nil {
			out = map[string]any{}
		}
	}
	msgs := make([]json.RawMessage, 0, len(events))
	for _, e := range events {
		if json.Valid(e) {
			msgs = append(msgs, json.RawMessage(e))
		} else {
			b, _ := json.Marshal(string(e))
			msgs = append(msgs, b)
		}
	}
	out["messages"] = msgs
	out["count"] = len(events)
	b, err := json.Marshal(out)
	if err != nil {
		return []byte(`{}`)
	}
	return b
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
	a.stopLife()
	if err := a.waitSupervisors(ctx); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// waitSupervisors waits for the process supervisors to return, or for ctx.
func (a *adapter) waitSupervisors(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		a.supervisors.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("adapter %s: waiting for sidecar to exit: %w", a.name, ctx.Err())
	}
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
