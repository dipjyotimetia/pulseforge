package host

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"

	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/port"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	defaultCreditWindow = 256
	socketWait          = 5 * time.Second
	// pipeWaitDelay bounds how long reaping a dead sidecar waits for its
	// stderr pipe, which a stray grandchild may still hold open.
	pipeWaitDelay = 2 * time.Second
)

// Errors callers can match with errors.Is.
var (
	// ErrShutdown reports a registration attempted after Shutdown.
	ErrShutdown = errors.New("host shut down")
	// ErrAlreadyRegistered reports a second adapter under one name.
	ErrAlreadyRegistered = errors.New("already registered")
	// ErrNotRegistered reports a lookup of an unknown adapter name.
	ErrNotRegistered = errors.New("not registered")
	// ErrNotConnected reports a sidecar call made while the adapter has no
	// connection (after shutdown, or between a crash and its restart).
	ErrNotConnected = errors.New("adapter not connected")
)

// Options configures the host-wide execute window and deadline grace.
type Options struct {
	CreditWindow int
	Grace        time.Duration
	// OnCreditResume ends a credit wait, including cancellation.
	OnCreditResume func()
	// OnCreditStarve is called when an execute must wait for a credit.
	OnCreditStarve func()
	Clock          port.Clock
	// AdapterLog receives a bounded copy of each sidecar's stderr, each
	// line prefixed with the adapter name. Nil keeps only the tail, for
	// errors.
	AdapterLog io.Writer
	// ChildEnv is the environment of spawned sidecars; nil inherits this
	// process's.
	ChildEnv []string
}

// Host registers built-in adapters and supervises sidecar processes.
type Host struct {
	opt      Options
	mu       sync.Mutex
	adapters map[string]*adapter
	closed   bool
}

// New returns a host. A non-positive CreditWindow selects the default of 256.
func New(opt Options) *Host {
	if opt.CreditWindow <= 0 {
		opt.CreditWindow = defaultCreditWindow
	}
	return &Host{
		opt:      opt,
		adapters: make(map[string]*adapter),
	}
}

// Register adds an in-process adapter under name. Its calls are bounded
// by the credit window and run on a watchdog goroutine, so an adapter that
// ignores its context cannot hold the caller past its deadline.
func (h *Host) Register(name string, b port.Builtin) {
	h.register(name, b, false)
}

// RegisterInline adds a trusted in-process adapter under name: one that
// honours its context's deadline (the engine's own HTTP, gRPC, WebSocket
// and driver adapters). Its calls run on the caller's goroutine with no
// credit window and no watchdog, because the callers (executors and users)
// already bound how many run at once, and a per-call goroutine, channel
// and credit cost more than the adapter itself at tens of thousands of
// operations a second. The credit window exists for sidecars, whose
// stream it protects.
func (h *Host) RegisterInline(name string, b port.Builtin) {
	h.register(name, b, true)
}

func (h *Host) register(name string, b port.Builtin, inline bool) {
	a := newAdapter(name, h.opt)
	a.builtin = b
	a.inline = inline
	a.healthy = true
	h.mu.Lock()
	defer h.mu.Unlock()
	h.adapters[name] = a
}

// Dial connects to an adapter that is already listening on socketPath and
// calls Describe.
func (h *Host) Dial(ctx context.Context, name, socketPath string) error {
	conn, client, shapes, err := dialDescribe(ctx, socketPath)
	if err != nil {
		return err
	}
	a := newAdapter(name, h.opt)
	a.conn = conn
	a.client = client
	a.shapes = shapes
	a.socket = socketPath
	a.healthy = true
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		_ = conn.Close()
		return ErrShutdown
	}
	if _, exists := h.adapters[name]; exists {
		_ = conn.Close()
		return fmt.Errorf("adapter %q %w", name, ErrAlreadyRegistered)
	}
	h.adapters[name] = a
	return nil
}

// Spawn starts binary with args, appending "-socket socketPath" when args do
// not already contain that flag. A stale socket is removed. The child must
// accept connections within 5s. The child is restarted once if it exits; a
// second death leaves the adapter unhealthy.
func (h *Host) Spawn(ctx context.Context, name, socketPath, binary string, args ...string) error {
	if !hasSocketFlag(args) {
		args = append(append([]string{}, args...), "-socket", socketPath)
	} else {
		args = append([]string{}, args...)
	}
	if err := removeSocket(socketPath); err != nil {
		return err
	}
	a := newAdapter(name, h.opt)
	cmd := exec.Command(binary, args...)
	cmd.Env = h.opt.ChildEnv
	cmd.Stderr = a.stderrWriter()
	cmd.WaitDelay = pipeWaitDelay
	if err := cmd.Start(); err != nil {
		return err
	}
	waitCtx, cancel := context.WithTimeout(ctx, socketWait)
	defer cancel()
	if err := waitSocket(waitCtx, socketPath); err != nil {
		killWait(cmd)
		return fmt.Errorf("adapter %q did not accept %s: %w", name, socketPath, err)
	}
	conn, client, shapes, err := dialDescribeRetry(waitCtx, socketPath)
	if err != nil {
		killWait(cmd)
		return err
	}
	a.managed = true
	a.env = h.opt.ChildEnv
	a.binary = binary
	a.args = args
	a.socket = socketPath
	a.cmd = cmd
	a.conn = conn
	a.client = client
	a.shapes = shapes
	a.healthy = true

	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		_ = conn.Close()
		killWait(cmd)
		return ErrShutdown
	}
	if _, exists := h.adapters[name]; exists {
		h.mu.Unlock()
		_ = conn.Close()
		killWait(cmd)
		return fmt.Errorf("adapter %q %w", name, ErrAlreadyRegistered)
	}
	h.adapters[name] = a
	h.mu.Unlock()
	a.goSupervise(cmd)
	return nil
}

// killWait stops a child that never became a supervised adapter and reaps
// it.
func killWait(cmd *exec.Cmd) {
	_ = cmd.Process.Kill()
	_, _ = cmd.Process.Wait()
}

// Port returns the interpreter-facing port for a registered adapter.
func (h *Host) Port(name string) (port.AdapterPort, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	a, ok := h.adapters[name]
	if !ok {
		return nil, fmt.Errorf("adapter %q %w", name, ErrNotRegistered)
	}
	return a, nil
}

// Kinds returns the op kinds a sidecar adapter's Describe offered. A
// built-in adapter, or an unknown name, reports false.
func (h *Host) Kinds(name string) ([]string, bool) {
	h.mu.Lock()
	a := h.adapters[name]
	h.mu.Unlock()
	if a == nil || a.builtin != nil {
		return nil, false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]string, 0, len(a.shapes))
	for k := range a.shapes {
		out = append(out, k)
	}
	slices.Sort(out)
	return out, true
}

// Healthy reports whether name is registered and currently usable.
func (h *Host) Healthy(name string) bool {
	h.mu.Lock()
	a := h.adapters[name]
	h.mu.Unlock()
	if a == nil {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.healthy && !a.shuttingDown
}

// Shutdown tears down every adapter, closes sockets, and stops children.
// A second call is a no-op.
func (h *Host) Shutdown(ctx context.Context) error {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil
	}
	h.closed = true
	ads := make([]*adapter, 0, len(h.adapters))
	for _, a := range h.adapters {
		ads = append(ads, a)
	}
	h.mu.Unlock()
	var errs []error
	for _, a := range ads {
		if err := a.shutdown(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func hasSocketFlag(args []string) bool {
	for _, a := range args {
		if a == "-socket" || strings.HasPrefix(a, "-socket=") {
			return true
		}
	}
	return false
}

func removeSocket(path string) error {
	err := os.Remove(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func waitSocket(ctx context.Context, path string) error {
	deadline := time.Now().Add(socketWait)
	var last error
	for {
		if err := ctx.Err(); err != nil {
			if last != nil {
				return fmt.Errorf("%w: %v", err, last)
			}
			return err
		}
		if time.Now().After(deadline) {
			if last == nil {
				last = fmt.Errorf("timeout waiting for %s", path)
			}
			return last
		}
		c, err := net.DialTimeout("unix", path, 100*time.Millisecond)
		if err == nil {
			_ = c.Close()
			return nil
		}
		last = err
		timer := time.NewTimer(20 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
}

// dialDescribe connects to the adapter on socketPath and asks Describe
// for its kinds. The interaction shapes it returns are kept for the life of
// that connection: every op consults them, and asking per op made a burst
// of first ops each send its own Describe.
func dialDescribe(ctx context.Context, socketPath string) (*grpc.ClientConn, adapterv0.AdapterClient, map[string]string, error) {
	conn, err := grpc.NewClient("unix://"+socketPath, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, nil, nil, err
	}
	client := adapterv0.NewAdapterClient(conn)
	d, err := client.Describe(ctx, &adapterv0.DescribeRequest{})
	if err != nil {
		_ = conn.Close()
		return nil, nil, nil, err
	}
	shapes := make(map[string]string, len(d.GetKinds()))
	for _, k := range d.GetKinds() {
		shapes[k.GetName()] = k.GetInteractionShape()
	}
	return conn, client, shapes, nil
}

func dialDescribeRetry(ctx context.Context, socketPath string) (*grpc.ClientConn, adapterv0.AdapterClient, map[string]string, error) {
	var last error
	for range 50 {
		if err := ctx.Err(); err != nil {
			if last != nil {
				return nil, nil, nil, last
			}
			return nil, nil, nil, err
		}
		cctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		conn, client, shapes, err := dialDescribe(cctx, socketPath)
		cancel()
		if err == nil {
			return conn, client, shapes, nil
		}
		last = err
		select {
		case <-ctx.Done():
		case <-time.After(20 * time.Millisecond):
		}
	}
	return nil, nil, nil, last
}
