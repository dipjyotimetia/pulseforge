package host

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/internal/engine/port"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestHasSocketFlag(t *testing.T) {
	tests := []struct {
		args []string
		want bool
	}{
		{nil, false},
		{[]string{"-v"}, false},
		{[]string{"-socket", "/x"}, true},
		{[]string{"-socket=/x"}, true},
		{[]string{"--socket", "/x"}, false},
		{[]string{"-socketx"}, false},
	}
	for _, tt := range tests {
		t.Run(strings.Join(tt.args, " "), func(t *testing.T) {
			if got := hasSocketFlag(tt.args); got != tt.want {
				t.Fatalf("hasSocketFlag(%q) = %v, want %v", tt.args, got, tt.want)
			}
		})
	}
}

func TestRemoveSocket(t *testing.T) {
	dir := t.TempDir()
	present := dir + "/present.sock"
	if err := os.WriteFile(present, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := removeSocket(present); err != nil {
		t.Fatalf("remove present: %v", err)
	}
	if err := removeSocket(dir + "/missing.sock"); err != nil {
		t.Fatalf("remove missing: %v", err)
	}
	nonEmpty := dir + "/dir"
	if err := os.MkdirAll(nonEmpty+"/child", 0o700); err != nil {
		t.Fatal(err)
	}
	if err := removeSocket(nonEmpty); err == nil {
		t.Fatal("removing a non-empty directory succeeded")
	}
}

func TestWaitSocket(t *testing.T) {
	t.Run("cancelled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := waitSocket(ctx, "/nonexistent/pf.sock"); !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
	})
	t.Run("deadline keeps last dial error", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		err := waitSocket(ctx, "/nonexistent/pf.sock")
		if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "pf.sock") {
			t.Fatalf("err = %v, want deadline wrapping the dial error", err)
		}
	})
}

func TestApplyDeadline(t *testing.T) {
	clock := port.NewVirtual(1000)
	tests := []struct {
		name         string
		deadline     int64
		grace        time.Duration
		clock        port.Clock
		wantDeadline bool
		wantExpired  bool
	}{
		{name: "none", deadline: 0, clock: clock},
		{name: "nil clock monotonic offset ignored", deadline: 5000},
		{name: "nil clock unix past", deadline: unixDeadlineFloor, wantDeadline: true, wantExpired: true},
		{name: "nil clock unix future", deadline: time.Now().Add(time.Hour).UnixNano(), wantDeadline: true},
		{name: "clock past", deadline: 500, clock: clock, wantDeadline: true, wantExpired: true},
		{name: "clock past within grace", deadline: 500, grace: time.Hour, clock: clock, wantDeadline: true},
		{name: "clock future", deadline: 1000 + int64(time.Hour), clock: clock, wantDeadline: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := applyDeadline(t.Context(), tt.deadline, tt.grace, tt.clock)
			defer cancel()
			if _, ok := ctx.Deadline(); ok != tt.wantDeadline {
				t.Fatalf("has deadline = %v, want %v", ok, tt.wantDeadline)
			}
			if expired := ctx.Err() != nil; expired != tt.wantExpired {
				t.Fatalf("expired = %v, want %v", expired, tt.wantExpired)
			}
		})
	}
}

func TestNormalizeBuiltin(t *testing.T) {
	clock := port.NewVirtual(100)
	req := port.ExecuteRequest{OpID: 7}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	tests := []struct {
		name      string
		ctx       context.Context
		r         execResult
		wantSt    adapterv0.Status
		wantClass string
	}{
		{name: "nil outcome is ok", ctx: t.Context(), wantSt: adapterv0.Status_OK},
		{name: "error", ctx: t.Context(), r: execResult{err: errors.New("boom")}, wantSt: adapterv0.Status_ERROR, wantClass: "error"},
		{name: "ctx error while live is an error", ctx: t.Context(), r: execResult{err: context.Canceled}, wantSt: adapterv0.Status_ERROR, wantClass: "error"},
		{name: "cancelled", ctx: cancelled, r: execResult{err: fmt.Errorf("wrapped: %w", context.Canceled)}, wantSt: adapterv0.Status_CANCELLED, wantClass: "cancelled"},
		{name: "outcome wins over error", ctx: t.Context(), r: execResult{out: &adapterv0.Outcome{Status: adapterv0.Status_OK}, err: errors.New("ignored")}, wantSt: adapterv0.Status_OK},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out := normalizeBuiltin(tt.r, tt.ctx, req, clock, 50)
			if out.GetStatus() != tt.wantSt || out.GetErrorClass() != tt.wantClass {
				t.Fatalf("got %s/%q, want %s/%q", out.GetStatus(), out.GetErrorClass(), tt.wantSt, tt.wantClass)
			}
			if out.GetOpId() != 7 {
				t.Fatalf("op id = %d", out.GetOpId())
			}
		})
	}
}

func TestStamp(t *testing.T) {
	clock := port.NewVirtual(100)
	tests := []struct {
		name     string
		in       *adapterv0.Outcome
		wantID   uint64
		wantD    int64
		wantC    int64
		wantStat adapterv0.Status
	}{
		{name: "nil", wantID: 3, wantD: 100, wantC: 100, wantStat: adapterv0.Status_OK},
		{name: "keeps own id", in: &adapterv0.Outcome{OpId: 9, DispatchedMonoNano: 10, CompletedMonoNano: 20}, wantID: 9, wantD: 10, wantC: 20},
		{name: "clamps completed", in: &adapterv0.Outcome{DispatchedMonoNano: 50, CompletedMonoNano: 20}, wantID: 3, wantD: 50, wantC: 50},
		{name: "fills completed", in: &adapterv0.Outcome{DispatchedMonoNano: 50}, wantID: 3, wantD: 50, wantC: 100},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out := stamp(tt.in, 3, clock)
			if out.GetOpId() != tt.wantID || out.GetDispatchedMonoNano() != tt.wantD || out.GetCompletedMonoNano() != tt.wantC || out.GetStatus() != tt.wantStat {
				t.Fatalf("got id=%d d=%d c=%d st=%s", out.GetOpId(), out.GetDispatchedMonoNano(), out.GetCompletedMonoNano(), out.GetStatus())
			}
		})
	}
}

func TestSubscribeHitDeadline(t *testing.T) {
	near, cancelNear := context.WithTimeout(t.Context(), subscribeDeadlineSlack/2)
	defer cancelNear()
	far, cancelFar := context.WithTimeout(t.Context(), time.Hour)
	defer cancelFar()
	tests := []struct {
		name string
		ctx  context.Context
		err  error
		want bool
	}{
		{name: "deadline status", ctx: t.Context(), err: status.Error(codes.DeadlineExceeded, "x"), want: true},
		{name: "no deadline", ctx: t.Context(), err: errors.New("eof")},
		{name: "near deadline", ctx: near, err: errors.New("eof"), want: true},
		{name: "far deadline", ctx: far, err: errors.New("eof")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := subscribeHitDeadline(tt.ctx, tt.err); got != tt.want {
				t.Fatalf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func TestTimeoutOutcomeAt(t *testing.T) {
	clock := port.NewVirtual(100)
	req := port.ExecuteRequest{OpID: 2}
	live := timeoutOutcomeAt(t.Context(), req, clock, 40)
	if live.GetStatus() != adapterv0.Status_TIMEOUT || live.GetErrorClass() != "timeout" || live.GetErrorMessage() != context.DeadlineExceeded.Error() {
		t.Fatalf("live ctx: %v", live)
	}
	if live.GetDispatchedMonoNano() != 40 {
		t.Fatalf("dispatched = %d, want 40", live.GetDispatchedMonoNano())
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if out := timeoutOutcomeAt(cancelled, req, clock, 40); out.GetStatus() != adapterv0.Status_CANCELLED {
		t.Fatalf("cancelled ctx: status %s", out.GetStatus())
	}
}

func TestEventCaptures(t *testing.T) {
	tests := []struct {
		name   string
		events [][]byte
		want   string
	}{
		{name: "none", want: `{"count":0,"messages":[]}`},
		{name: "json first", events: [][]byte{[]byte(`{"a":1}`), []byte(`raw`)}, want: `{"a":1,"count":2,"messages":[{"a":1},"raw"]}`},
		{name: "non-object first", events: [][]byte{[]byte(`null`)}, want: `{"count":1,"messages":[null]}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := eventCaptures(tt.events)
			var g, w any
			if err := json.Unmarshal(got, &g); err != nil {
				t.Fatal(err)
			}
			_ = json.Unmarshal([]byte(tt.want), &w)
			gb, _ := json.Marshal(g)
			wb, _ := json.Marshal(w)
			if !bytes.Equal(gb, wb) {
				t.Fatalf("got %s, want %s", got, tt.want)
			}
		})
	}
}

func TestCreditFrame(t *testing.T) {
	for _, tt := range []struct {
		in   int
		want uint32
	}{{-3, 0}, {0, 0}, {5, 5}} {
		if got := creditFrame(tt.in).GetCredit().GetWindowOps(); got != tt.want {
			t.Fatalf("creditFrame(%d) = %d, want %d", tt.in, got, tt.want)
		}
	}
}

func TestTailWriter(t *testing.T) {
	t.Run("keeps tail only", func(t *testing.T) {
		w := newTailWriter("a", nil)
		big := bytes.Repeat([]byte("x"), stderrTail+10)
		if n, err := w.Write(big); err != nil || n != len(big) {
			t.Fatalf("Write = %d, %v", n, err)
		}
		if got := len(w.Tail()); got != stderrTail {
			t.Fatalf("tail len = %d, want %d", got, stderrTail)
		}
	})
	t.Run("prefixes and cuts forwarded output", func(t *testing.T) {
		var out bytes.Buffer
		w := newTailWriter("kafka", &out)
		_, _ = w.Write([]byte("one\ntwo"))
		if got, want := out.String(), "adapter kafka: one\nadapter kafka: two\n"; got != want {
			t.Fatalf("forwarded %q, want %q", got, want)
		}
		_, _ = w.Write(bytes.Repeat([]byte("y"), stderrForward))
		out.Reset()
		_, _ = w.Write([]byte("more\n"))
		_, _ = w.Write([]byte("again\n"))
		if got, want := out.String(), "adapter kafka: further stderr output not shown\n"; got != want {
			t.Fatalf("after cut %q, want %q", got, want)
		}
	})
}

// failingServer answers Describe and ends every Execute stream with an
// error, as a sidecar that rejects the stream would.
type failingServer struct {
	adapterv0.UnimplementedAdapterServer
}

func (failingServer) Describe(context.Context, *adapterv0.DescribeRequest) (*adapterv0.AdapterDescriptor, error) {
	return &adapterv0.AdapterDescriptor{Name: "failing", ContractVersion: "0.1.0"}, nil
}

func (failingServer) Execute(stream grpc.BidiStreamingServer[adapterv0.ExecuteFrame, adapterv0.OutcomeFrame]) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	return status.Error(codes.Unavailable, "rejected")
}

func TestFailedStreamStopsItsLoops(t *testing.T) {
	sock := fmt.Sprintf("/tmp/pfh-fail-%d.sock", time.Now().UnixNano())
	t.Cleanup(func() { _ = os.Remove(sock) })
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	adapterv0.RegisterAdapterServer(srv, failingServer{})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	h := New(Options{})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := h.Dial(ctx, "failing", sock); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Shutdown(context.Background()) })
	p, err := h.Port("failing")
	if err != nil {
		t.Fatal(err)
	}
	out, err := p.Execute(ctx, port.ExecuteRequest{OpID: 1, Kind: "echo"})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_ADAPTER_FAULT {
		t.Fatalf("status = %s (%s)", out.GetStatus(), out.GetErrorMessage())
	}
	waitNoGoroutine(t, "(*adapter).sendLoop", 5*time.Second)
	waitNoGoroutine(t, "(*adapter).recvLoop", 5*time.Second)
}

// waitNoGoroutine fails the test unless no goroutine has fn on its stack
// within d.
func waitNoGoroutine(t *testing.T, fn string, d time.Duration) {
	t.Helper()
	deadline := time.Now().Add(d)
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if !bytes.Contains(buf[:n], []byte(fn)) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine running %s still alive after %v", fn, d)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestHostErrors(t *testing.T) {
	h := New(Options{})
	if _, err := h.Port("missing"); !errors.Is(err, ErrNotRegistered) || err.Error() != `adapter "missing" not registered` {
		t.Fatalf("Port err = %v", err)
	}
	if h.Healthy("missing") {
		t.Fatal("unregistered adapter reported healthy")
	}
	if err := h.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := h.Shutdown(t.Context()); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}
	if err := h.Spawn(t.Context(), "x", "/tmp/pfh-none.sock", "/nonexistent/binary"); err == nil {
		t.Fatal("Spawn of a missing binary succeeded")
	}
}

func TestSidecarCallsWithoutConnection(t *testing.T) {
	a := newAdapter("gone", Options{CreditWindow: 1})
	ctx := t.Context()
	if err := a.Prepare(ctx, nil, nil); !errors.Is(err, ErrNotConnected) {
		t.Fatalf("Prepare = %v", err)
	}
	if err := a.OpenSession(ctx, "s", nil); !errors.Is(err, ErrNotConnected) {
		t.Fatalf("OpenSession = %v", err)
	}
	if err := a.CloseSession(ctx, "s"); !errors.Is(err, ErrNotConnected) {
		t.Fatalf("CloseSession = %v", err)
	}
	if err := a.Teardown(ctx); err != nil {
		t.Fatalf("Teardown = %v", err)
	}
	out, err := a.Execute(ctx, port.ExecuteRequest{OpID: 4})
	if err != nil || out.GetStatus() != adapterv0.Status_ADAPTER_FAULT || out.GetErrorMessage() != "adapter unhealthy" {
		t.Fatalf("Execute = %v, %v", out, err)
	}
	if a.StderrTail() != "" {
		t.Fatalf("StderrTail = %q", a.StderrTail())
	}
	if err := a.shutdown(ctx); err != nil {
		t.Fatalf("shutdown = %v", err)
	}
}
