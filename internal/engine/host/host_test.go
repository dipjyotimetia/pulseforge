package host_test

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/examples/echo-adapter/go/echo"
	"github.com/dipjyotimetia/pulseforge/internal/engine/host"
	"github.com/dipjyotimetia/pulseforge/internal/engine/port"
	"github.com/dipjyotimetia/pulseforge/pkg/adaptersdk"
	"google.golang.org/grpc"
)

type gateBuiltin struct {
	release chan struct{}
	started chan struct{}
	calls   atomic.Int32
	max     atomic.Int32
	in      atomic.Int32
}

func (g *gateBuiltin) Descriptor() *adapterv0.AdapterDescriptor {
	return &adapterv0.AdapterDescriptor{Name: "gate", ContractVersion: "0.1.0"}
}
func (g *gateBuiltin) Prepare(context.Context, map[string]string, map[string]string) error {
	return nil
}
func (g *gateBuiltin) OpenSession(context.Context, string, map[string]string) error { return nil }
func (g *gateBuiltin) CloseSession(context.Context, string) error                   { return nil }
func (g *gateBuiltin) Shutdown(context.Context) error                               { return nil }
func (g *gateBuiltin) Execute(ctx context.Context, _ string, op *adapterv0.Operation) (*adapterv0.Outcome, error) {
	cur := g.in.Add(1)
	g.calls.Add(1)
	for {
		old := g.max.Load()
		if cur <= old || g.max.CompareAndSwap(old, cur) {
			break
		}
	}
	defer g.in.Add(-1)
	if g.started != nil {
		select {
		case g.started <- struct{}{}:
		default:
		}
	}
	select {
	case <-ctx.Done():
		return &adapterv0.Outcome{OpId: op.GetOpId(), Status: adapterv0.Status_CANCELLED}, nil
	case <-g.release:
		return &adapterv0.Outcome{OpId: op.GetOpId(), Status: adapterv0.Status_OK}, nil
	}
}

type noopBuiltin struct{}

func (noopBuiltin) Descriptor() *adapterv0.AdapterDescriptor {
	return &adapterv0.AdapterDescriptor{Name: "noop", ContractVersion: "0.1.0"}
}
func (noopBuiltin) Prepare(context.Context, map[string]string, map[string]string) error {
	return nil
}
func (noopBuiltin) OpenSession(context.Context, string, map[string]string) error { return nil }
func (noopBuiltin) CloseSession(context.Context, string) error                   { return nil }
func (noopBuiltin) Shutdown(context.Context) error                               { return nil }
func (noopBuiltin) Execute(_ context.Context, _ string, op *adapterv0.Operation) (*adapterv0.Outcome, error) {
	return &adapterv0.Outcome{OpId: op.GetOpId(), Status: adapterv0.Status_OK}, nil
}

type blockBuiltin struct {
	release chan struct{}
	calls   atomic.Int32
}

func (b *blockBuiltin) Descriptor() *adapterv0.AdapterDescriptor {
	return &adapterv0.AdapterDescriptor{Name: "block", ContractVersion: "0.1.0"}
}
func (b *blockBuiltin) Prepare(context.Context, map[string]string, map[string]string) error {
	return nil
}
func (b *blockBuiltin) OpenSession(context.Context, string, map[string]string) error {
	return nil
}
func (b *blockBuiltin) CloseSession(context.Context, string) error { return nil }
func (b *blockBuiltin) Shutdown(context.Context) error             { return nil }
func (b *blockBuiltin) Execute(context.Context, string, *adapterv0.Operation) (*adapterv0.Outcome, error) {
	b.calls.Add(1)
	<-b.release
	return &adapterv0.Outcome{Status: adapterv0.Status_OK}, nil
}

func TestCreditWindowAndCancel(t *testing.T) {
	g := &gateBuiltin{release: make(chan struct{}), started: make(chan struct{}, 2)}
	h := host.New(host.Options{CreditWindow: 2})
	h.Register("gate", g)
	p, err := h.Port("gate")
	if err != nil {
		t.Fatal(err)
	}
	if got := p.Credits(); got != 2 {
		t.Fatalf("credits = %d, want 2", got)
	}

	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		id := uint64(i + 1)
		wg.Go(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if _, err := p.Execute(ctx, port.ExecuteRequest{OpID: id, Kind: "hold"}); err != nil {
				t.Errorf("execute: %v", err)
			}
		})
	}
	for i := 0; i < 2; i++ {
		select {
		case <-g.started:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for in-flight calls")
		}
	}
	if got := p.Credits(); got != 0 {
		t.Fatalf("credits = %d, want 0", got)
	}
	if g.max.Load() != 2 {
		t.Fatalf("max in flight = %d, want 2", g.max.Load())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	start := time.Now()
	out, err := p.Execute(ctx, port.ExecuteRequest{OpID: 3, Kind: "hold"})
	elapsed := time.Since(start)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	if elapsed > time.Second {
		t.Fatalf("blocked caller returned in %s", elapsed)
	}
	if out.GetStatus() != adapterv0.Status_TIMEOUT && out.GetStatus() != adapterv0.Status_CANCELLED {
		t.Fatalf("status = %s", out.GetStatus())
	}
	if g.calls.Load() != 2 {
		t.Fatalf("builtin calls = %d, want 2", g.calls.Load())
	}
	close(g.release)
	wg.Wait()

	fresh := host.New(host.Options{CreditWindow: 2})
	blocker := &blockBuiltin{release: make(chan struct{})}
	fresh.Register("block", blocker)
	bp, err := fresh.Port("block")
	if err != nil {
		t.Fatal(err)
	}
	cancelled, stop := context.WithCancel(context.Background())
	stop()
	start = time.Now()
	out, err = bp.Execute(cancelled, port.ExecuteRequest{OpID: 9, Kind: "block"})
	if err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("cancelled execute hung")
	}
	if out.GetStatus() != adapterv0.Status_CANCELLED {
		t.Fatalf("cancelled status = %s", out.GetStatus())
	}
	if blocker.calls.Load() != 0 {
		t.Fatalf("cancelled execute entered builtin %d times", blocker.calls.Load())
	}

	hung := make(chan struct{})
	go func() {
		tctx, tcancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer tcancel()
		out, err = bp.Execute(tctx, port.ExecuteRequest{OpID: 10, Kind: "block"})
		close(hung)
	}()
	select {
	case <-hung:
	case <-time.After(2 * time.Second):
		t.Fatal("execute ignored context")
	}
	if out.GetStatus() != adapterv0.Status_TIMEOUT && out.GetStatus() != adapterv0.Status_CANCELLED {
		t.Fatalf("timeout status = %s", out.GetStatus())
	}
	close(blocker.release)
}

func TestBuiltinTimestamps(t *testing.T) {
	h := host.New(host.Options{})
	h.Register("noop", noopBuiltin{})
	p, err := h.Port("noop")
	if err != nil {
		t.Fatal(err)
	}
	if p.Credits() != 256 {
		t.Fatalf("default credits = %d", p.Credits())
	}
	out, err := p.Execute(context.Background(), port.ExecuteRequest{OpID: 4, Kind: "noop"})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetDispatchedMonoNano() == 0 || out.GetCompletedMonoNano() == 0 {
		t.Fatalf("timestamps not filled: %+v", out)
	}
	if out.GetCompletedMonoNano() < out.GetDispatchedMonoNano() {
		t.Fatalf("completed %d < dispatched %d", out.GetCompletedMonoNano(), out.GetDispatchedMonoNano())
	}
}

func TestDialEcho(t *testing.T) {
	sock := shortSock("dial")
	defer os.Remove(sock)
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	echo.NewServer().Register(srv)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	h := host.New(host.Options{})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := h.Dial(ctx, "echo", sock); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Shutdown(context.Background()) })
	if !h.Healthy("echo") {
		t.Fatal("dialed echo is not healthy")
	}
	p, err := h.Port("echo")
	if err != nil {
		t.Fatal(err)
	}
	out, err := p.Execute(ctx, port.ExecuteRequest{OpID: 1, Kind: "echo", Payload: []byte("ping")})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("status = %s (%s)", out.GetStatus(), out.GetErrorMessage())
	}
}

func TestSpawnRestart(t *testing.T) {
	root := moduleRoot(t)
	bin := filepath.Join(t.TempDir(), "echo")
	cmd := exec.Command("go", "build", "-buildvcs=false", "-o", bin, "./examples/echo-adapter/go")
	cmd.Dir = root
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Skipf("cannot build echo adapter: %v: %s", err, out)
	}
	sock := shortSock("spawn")
	defer os.Remove(sock)

	h := host.New(host.Options{CreditWindow: 4})
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := h.Spawn(ctx, "echo", sock, bin); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Shutdown(context.Background()) })

	pid1 := waitPID(t, sock, 0, 5*time.Second)
	p, err := h.Port("echo")
	if err != nil {
		t.Fatal(err)
	}
	if out, err := p.Execute(ctx, port.ExecuteRequest{OpID: 1, Kind: "echo", Payload: []byte("ping")}); err != nil || out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("initial execute status=%s err=%v", out.GetStatus(), err)
	}

	if err := syscall.Kill(pid1, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	pid2 := waitReady(t, h, p, sock, pid1, 8*time.Second)
	if pid2 == pid1 {
		t.Fatal("adapter did not restart")
	}

	if err := syscall.Kill(pid2, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for h.Healthy("echo") && time.Now().Before(deadline) {
		time.Sleep(30 * time.Millisecond)
	}
	if h.Healthy("echo") {
		t.Fatal("adapter still healthy after second death")
	}
	faultCtx, faultCancel := context.WithTimeout(context.Background(), time.Second)
	defer faultCancel()
	done := make(chan struct{})
	var out *adapterv0.Outcome
	var execErr error
	go func() {
		out, execErr = p.Execute(faultCtx, port.ExecuteRequest{OpID: 2, Kind: "echo", Payload: []byte("ping")})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("execute hung after adapter fault")
	}
	if execErr != nil {
		t.Fatal(execErr)
	}
	if out.GetStatus() != adapterv0.Status_ADAPTER_FAULT {
		t.Fatalf("status = %s (%s)", out.GetStatus(), out.GetErrorMessage())
	}
}

type stallServer struct {
	adapterv0.UnimplementedAdapterServer
}

func (stallServer) Describe(context.Context, *adapterv0.DescribeRequest) (*adapterv0.AdapterDescriptor, error) {
	return &adapterv0.AdapterDescriptor{Name: "stall", ContractVersion: "0.1.0"}, nil
}

func (stallServer) Execute(stream grpc.BidiStreamingServer[adapterv0.ExecuteFrame, adapterv0.OutcomeFrame]) error {
	<-stream.Context().Done()
	return nil
}

func TestExecuteHonoursContextWhenServerStopsReading(t *testing.T) {
	sock := shortSock("stall")
	defer os.Remove(sock)
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	adapterv0.RegisterAdapterServer(srv, stallServer{})
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	h := host.New(host.Options{})
	dctx, dcancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer dcancel()
	if err := h.Dial(dctx, "stall", sock); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Shutdown(context.Background()) })
	p, err := h.Port("stall")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	done := make(chan struct{})
	var out *adapterv0.Outcome
	var execErr error
	start := time.Now()
	go func() {
		out, execErr = p.Execute(ctx, port.ExecuteRequest{OpID: 1, Kind: "echo", Payload: []byte("ping")})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("execute blocked past 2s")
	}
	if time.Since(start) >= 2*time.Second {
		t.Fatalf("returned in %s", time.Since(start))
	}
	if execErr != nil {
		t.Fatal(execErr)
	}
	if out.GetStatus() != adapterv0.Status_TIMEOUT && out.GetStatus() != adapterv0.Status_CANCELLED {
		t.Fatalf("status = %s", out.GetStatus())
	}
}

func shortSock(name string) string {
	return fmt.Sprintf("/tmp/pfh-%s-%d.sock", name, time.Now().UnixNano())
}

func moduleRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found")
		}
		dir = parent
	}
}

func waitPID(t *testing.T, sock string, except int, d time.Duration) int {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		for _, pid := range livePIDs(sock) {
			if pid != except {
				return pid
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("no adapter process for %s", sock)
	return 0
}

func waitReady(t *testing.T, h *host.Host, p port.AdapterPort, sock string, old int, d time.Duration) int {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		for _, pid := range livePIDs(sock) {
			if pid == old {
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			out, err := p.Execute(ctx, port.ExecuteRequest{OpID: uint64(pid), Kind: "echo", Payload: []byte("ping")})
			cancel()
			if h.Healthy("echo") || (err == nil && out.GetStatus() == adapterv0.Status_OK) {
				return pid
			}
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatal("adapter did not become ready after restart")
	return 0
}

func livePIDs(socketPath string) []int {
	ents, err := os.ReadDir("/proc")
	if err != nil {
		return nil
	}
	self := os.Getpid()
	needle := []byte(socketPath)
	var pids []int
	for _, e := range ents {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid == self {
			continue
		}
		cmd, err := os.ReadFile("/proc/" + e.Name() + "/cmdline")
		if err != nil || !bytes.Contains(cmd, needle) {
			continue
		}
		if isZombie(pid) {
			continue
		}
		pids = append(pids, pid)
	}
	return pids
}

func TestCreditStarvationNotified(t *testing.T) {
	var starved, resumed atomic.Int32
	h := host.New(host.Options{CreditWindow: 1, OnCreditResume: func() { resumed.Add(1) }, OnCreditStarve: func() { starved.Add(1) }})
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	h.Register("gate", &gateBuiltin{release: release, started: started})
	p, err := h.Port("gate")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	errCh := make(chan error, 2)
	go func() {
		_, err := p.Execute(ctx, port.ExecuteRequest{OpID: 1})
		errCh <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("first execute did not start")
	}
	go func() {
		_, err := p.Execute(ctx, port.ExecuteRequest{OpID: 2})
		errCh <- err
	}()
	deadline := time.Now().Add(time.Second)
	for starved.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	close(release)
	if starved.Load() == 0 {
		t.Fatal("credit starvation was not reported")
	}
	for i := 0; i < 2; i++ {
		if err := <-errCh; err != nil {
			t.Fatal(err)
		}
	}
	if resumed.Load() != starved.Load() {
		t.Fatal("unbalanced wait notifications")
	}
}

func isZombie(pid int) bool {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return true
	}
	s := string(b)
	i := strings.LastIndex(s, ")")
	if i < 0 || i+2 >= len(s) {
		return false
	}
	return s[i+2] == 'Z'
}

// Two sessions number their ops from 1, so both send op 1 at once. Each must
// get its own outcome back under its own op id.
func TestSidecarSessionsWithSameOpID(t *testing.T) {
	sock := shortSock("opid")
	defer os.Remove(sock)
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	echo.NewServer().Register(srv)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	h := host.New(host.Options{})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := h.Dial(ctx, "echo", sock); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Shutdown(context.Background()) })
	p, err := h.Port("echo")
	if err != nil {
		t.Fatal(err)
	}
	type result struct {
		out *adapterv0.Outcome
		err error
	}
	slow := make(chan result, 1)
	go func() {
		out, err := p.Execute(ctx, port.ExecuteRequest{OpID: 1, SessionKey: "a", Kind: "echo", Payload: []byte("slow")})
		slow <- result{out, err}
	}()
	time.Sleep(20 * time.Millisecond) // let the slow op reach the sidecar first
	fast, err := p.Execute(ctx, port.ExecuteRequest{OpID: 1, SessionKey: "b", Kind: "echo", Payload: []byte("fast")})
	if err != nil {
		t.Fatal(err)
	}
	r := <-slow
	if r.err != nil {
		t.Fatal(r.err)
	}
	for name, c := range map[string]struct {
		out  *adapterv0.Outcome
		want string
	}{"slow": {r.out, "c2xvdw=="}, "fast": {fast, "ZmFzdA=="}} {
		if c.out.GetStatus() != adapterv0.Status_OK || c.out.GetOpId() != 1 {
			t.Fatalf("%s: status %s op %d (%s)", name, c.out.GetStatus(), c.out.GetOpId(), c.out.GetErrorMessage())
		}
		if !bytes.Contains(c.out.GetCapturesJson(), []byte(c.want)) {
			t.Fatalf("%s got another op's outcome: %s", name, c.out.GetCapturesJson())
		}
	}
}

// foreignClockBuiltin stamps outcomes from its own process-start clock, the
// way adapters that keep a private monotonic origin do.
type foreignClockBuiltin struct{ noopBuiltin }

func (foreignClockBuiltin) Execute(_ context.Context, _ string, op *adapterv0.Operation) (*adapterv0.Outcome, error) {
	time.Sleep(2 * time.Millisecond)
	return &adapterv0.Outcome{
		OpId:               op.GetOpId(),
		Status:             adapterv0.Status_OK,
		DispatchedMonoNano: 1_000,
		FirstByteMonoNano:  1_500_000,
		CompletedMonoNano:  2_001_000,
	}, nil
}

func TestForeignClockStampsAreRebased(t *testing.T) {
	clock := port.NewSystem()
	h := host.New(host.Options{Clock: clock})
	h.Register("foreign", foreignClockBuiltin{})
	p, err := h.Port("foreign")
	if err != nil {
		t.Fatal(err)
	}
	before := clock.Mono()
	out, err := p.Execute(context.Background(), port.ExecuteRequest{OpID: 7, Kind: "x"})
	if err != nil {
		t.Fatal(err)
	}
	after := clock.Mono()
	d, fb, c := out.GetDispatchedMonoNano(), out.GetFirstByteMonoNano(), out.GetCompletedMonoNano()
	if d < before || c > after {
		t.Fatalf("stamps [%d,%d] outside host bracket [%d,%d]", d, c, before, after)
	}
	if c-d != 2_000_000 {
		t.Fatalf("duration %d, want the adapter's 2ms", c-d)
	}
	if fb-d != 1_499_000 {
		t.Fatalf("first byte offset %d, want 1.499ms", fb-d)
	}
}

// cancelServer reads frames and reports the op ids it is told to cancel.
type cancelServer struct {
	adapterv0.UnimplementedAdapterServer
	cancels chan uint64
}

func (cancelServer) Describe(context.Context, *adapterv0.DescribeRequest) (*adapterv0.AdapterDescriptor, error) {
	return &adapterv0.AdapterDescriptor{Name: "slow", ContractVersion: "0.1.0"}, nil
}

func (c cancelServer) Execute(stream grpc.BidiStreamingServer[adapterv0.ExecuteFrame, adapterv0.OutcomeFrame]) error {
	for {
		f, err := stream.Recv()
		if err != nil {
			return nil
		}
		if cn := f.GetCancel(); cn != nil {
			c.cancels <- cn.GetOpId()
		}
	}
}

// An operation the engine stops waiting for is cancelled in the sidecar
// too, so it does not keep running and holding a credit.
func TestAbandonedSidecarOpIsCancelled(t *testing.T) {
	sock := shortSock("cancel")
	defer os.Remove(sock)
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	cs := cancelServer{cancels: make(chan uint64, 4)}
	adapterv0.RegisterAdapterServer(srv, cs)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	h := host.New(host.Options{})
	dctx, dcancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer dcancel()
	if err := h.Dial(dctx, "slow", sock); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Shutdown(context.Background()) })
	p, err := h.Port("slow")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := p.Execute(ctx, port.ExecuteRequest{OpID: 7, Kind: "echo"}); err != nil {
		t.Fatal(err)
	}
	select {
	case id := <-cs.cancels:
		if id == 0 {
			t.Fatal("cancel for op 0")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the sidecar never got a Cancel frame")
	}
}

// describeCounter is the echo handler with a slow Describe that counts its
// calls.
type describeCounter struct {
	*echo.Server
	calls atomic.Int32
}

func (d *describeCounter) Describe(ctx context.Context) (*adapterv0.AdapterDescriptor, error) {
	d.calls.Add(1)
	time.Sleep(20 * time.Millisecond)
	return d.Server.Describe(ctx)
}

// The interaction shapes come from the Describe that Dial makes, so the
// first ops of a run, however many start at once, do not each ask again.
func TestConcurrentFirstOpsShareOneDescribe(t *testing.T) {
	sock := shortSock("desc")
	defer os.Remove(sock)
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	dc := &describeCounter{Server: echo.NewServer()}
	adapterv0.RegisterAdapterServer(srv, adaptersdk.NewServer(dc))
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	h := host.New(host.Options{CreditWindow: 64})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := h.Dial(ctx, "echo", sock); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Shutdown(context.Background()) })
	p, err := h.Port("echo")
	if err != nil {
		t.Fatal(err)
	}
	const ops = 32
	var wg sync.WaitGroup
	for i := range ops {
		wg.Go(func() {
			out, err := p.Execute(ctx, port.ExecuteRequest{OpID: uint64(i + 1), Kind: "echo", Payload: []byte("ping")})
			if err != nil || out.GetStatus() != adapterv0.Status_OK {
				t.Errorf("op %d: %s %v", i, out.GetStatus(), err)
			}
		})
	}
	wg.Wait()
	if n := dc.calls.Load(); n != 1 {
		t.Fatalf("Describe called %d times for %d concurrent first ops, want 1 (Dial's)", n, ops)
	}
}
