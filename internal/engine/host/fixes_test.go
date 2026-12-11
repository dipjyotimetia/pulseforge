package host_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/internal/adapters/kafka"
	"github.com/dipjyotimetia/pulseforge/internal/engine/host"
	"github.com/dipjyotimetia/pulseforge/internal/engine/port"
	"google.golang.org/grpc"
)

// Regression (A2): when the caller gives up on a built-in that ignores its
// context, the credit stays taken until the adapter returns, and the call
// is counted as an orphan meanwhile.
func TestCreditHeldUntilBuiltinReturns(t *testing.T) {
	h := host.New(host.Options{CreditWindow: 1})
	blocker := &blockBuiltin{release: make(chan struct{})}
	h.Register("block", blocker)
	p, err := h.Port("block")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	out, err := p.Execute(ctx, port.ExecuteRequest{OpID: 1, Kind: "block"})
	cancel()
	if err != nil || out.GetStatus() != adapterv0.Status_TIMEOUT {
		t.Fatalf("status %s err %v", out.GetStatus(), err)
	}
	orphans := p.(interface{ Orphans() int64 })
	if p.Credits() != 0 || orphans.Orphans() != 1 {
		t.Fatalf("after abandon: credits %d orphans %d, want 0 and 1", p.Credits(), orphans.Orphans())
	}
	// A second call cannot start while the first still runs.
	ctx, cancel = context.WithTimeout(context.Background(), 100*time.Millisecond)
	out, _ = p.Execute(ctx, port.ExecuteRequest{OpID: 2, Kind: "block"})
	cancel()
	if out.GetStatus() != adapterv0.Status_TIMEOUT || blocker.calls.Load() != 1 {
		t.Fatalf("second call: status %s calls %d", out.GetStatus(), blocker.calls.Load())
	}
	close(blocker.release)
	deadline := time.Now().Add(5 * time.Second)
	for (p.Credits() != 1 || orphans.Orphans() != 0) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if p.Credits() != 1 || orphans.Orphans() != 0 {
		t.Fatalf("after return: credits %d orphans %d", p.Credits(), orphans.Orphans())
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// Regression (H5): a restarted sidecar gets the run's Prepare and open
// sessions back before it takes work, and its stderr reaches the log.
func TestRestartReplaysPrepareAndSessions(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "prepsidecar")
	cmd := exec.Command("go", "build", "-buildvcs=false", "-o", bin, "./internal/engine/host/testdata/prepsidecar")
	cmd.Dir = moduleRoot(t)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Skipf("cannot build test sidecar: %v: %s", err, out)
	}
	sock := shortSock("prep")
	defer os.Remove(sock)
	log := &syncBuffer{}
	h := host.New(host.Options{CreditWindow: 4, AdapterLog: log})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := h.Spawn(ctx, "prep", sock, bin); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Shutdown(context.Background()) })
	p, err := h.Port("prep")
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Prepare(ctx, map[string]string{"k": "v"}, map[string]string{"mode": "franz"}); err != nil {
		t.Fatal(err)
	}
	if err := p.OpenSession(ctx, "s1", nil); err != nil {
		t.Fatal(err)
	}
	state := func() (string, int, bool) {
		octx, ocancel := context.WithTimeout(ctx, time.Second)
		defer ocancel()
		out, err := p.Execute(octx, port.ExecuteRequest{OpID: 1, Kind: "state"})
		if err != nil || out.GetStatus() != adapterv0.Status_OK {
			return "", 0, false
		}
		var c struct {
			Mode     string `json:"mode"`
			Sessions int    `json:"sessions"`
		}
		_ = json.Unmarshal(out.GetCapturesJson(), &c)
		return c.Mode, c.Sessions, true
	}
	if mode, n, ok := state(); !ok || mode != "franz" || n != 1 {
		t.Fatalf("before crash: mode %q sessions %d ok %v", mode, n, ok)
	}
	cctx, ccancel := context.WithTimeout(ctx, time.Second)
	_, _ = p.Execute(cctx, port.ExecuteRequest{OpID: 2, Kind: "crash"})
	ccancel()
	deadline := time.Now().Add(10 * time.Second)
	for {
		mode, n, ok := state()
		if ok {
			if mode != "franz" || n != 1 {
				t.Fatalf("after restart: mode %q sessions %d; Prepare/sessions were not replayed", mode, n)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("sidecar did not come back")
		}
		time.Sleep(30 * time.Millisecond)
	}
	if !strings.Contains(log.String(), "adapter prep: boom: crash requested") {
		t.Fatalf("stderr not forwarded: %q", log.String())
	}
}

// Regression (H6): a Subscribe-shaped kind (kafka consume) goes over the
// Subscribe RPC and returns the event in captures.
func TestSubscribeKindUsesSubscribeRPC(t *testing.T) {
	sock := shortSock("kafka")
	defer os.Remove(sock)
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	adapterv0.RegisterAdapterServer(gs, kafka.New(kafka.NewMemory()))
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()
	h := host.New(host.Options{})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := h.Dial(ctx, "kafka", sock); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = h.Shutdown(context.Background()) }()
	p, _ := h.Port("kafka")
	if err := p.Prepare(ctx, nil, map[string]string{"broker": "memory"}); err != nil {
		t.Fatal(err)
	}
	for _, v := range []string{"one", "two"} {
		out, err := p.Execute(ctx, port.ExecuteRequest{OpID: 1, Kind: "produce", Payload: []byte(`{"topic":"orders","value":"` + v + `"}`)})
		if err != nil || out.GetStatus() != adapterv0.Status_OK {
			t.Fatalf("produce: %s %v", out.GetStatus(), err)
		}
	}
	out, err := p.Execute(ctx, port.ExecuteRequest{OpID: 2, Kind: "consume", Payload: []byte(`{"topic":"orders","group":"g","count":2}`)})
	if err != nil || out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("consume: %s %s %v", out.GetStatus(), out.GetErrorMessage(), err)
	}
	var c struct {
		Value string `json:"value"`
		Count int    `json:"count"`
	}
	if err := json.Unmarshal(out.GetCapturesJson(), &c); err != nil || c.Value != "one" || c.Count != 2 {
		t.Fatalf("captures %s", out.GetCapturesJson())
	}
	// Nothing left: the op ends at its deadline as a timeout.
	tctx, tcancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer tcancel()
	out, _ = p.Execute(tctx, port.ExecuteRequest{OpID: 3, Kind: "consume", Payload: []byte(`{"topic":"orders","group":"g"}`)})
	if out.GetStatus() != adapterv0.Status_TIMEOUT {
		t.Fatalf("empty consume: %s", out.GetStatus())
	}
}
