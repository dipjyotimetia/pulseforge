package controller

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"google.golang.org/grpc/test/bufconn"
)

// A worker sets up (data, adapters) during the start lead, not after the
// shared start: the engine is called before the scheduled start and waits
// for it through AwaitStart, so a slow setup does not eat into the load
// window, whose hard end is absolute.
func TestWorkerSetsUpDuringTheStartLead(t *testing.T) {
	op := operator()
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 1, StartLead: time.Second})
	plan := testPlan("demo", int64(2*time.Second), 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	lis := bufconn.Listen(1 << 20)
	go func() { _ = m.Serve(lis) }()
	t.Cleanup(func() {
		m.Stop()
		_ = lis.Close()
	})
	go func() {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if _, _, _, ok := m.WorkerAssignment("w1"); ok {
				_ = m.Start(op, "demo")
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	var calledEarly, waited bool
	exec := func(ctx context.Context, cfg run.Config) (run.Summary, error) {
		if cfg.AwaitStart == nil || cfg.StartUnixNano == 0 || cfg.HardEndUnix == 0 {
			t.Errorf("engine got no start window: await %v start %d end %d", cfg.AwaitStart != nil, cfg.StartUnixNano, cfg.HardEndUnix)
			return run.Summary{BundleDir: bundleDir(t)}, nil
		}
		calledEarly = time.Now().UnixNano() < cfg.StartUnixNano
		window, err := cfg.AwaitStart(ctx)
		if err != nil {
			return run.Summary{}, err
		}
		waited = time.Now().UnixNano() >= window.StartUnixNano
		return run.Summary{BundleDir: bundleDir(t)}, nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	token := IssueToken(testSecret, RoleWorker, "w1")
	dial := func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }
	if err := RunWorker(ctx, WorkerConfig{Addr: "passthrough:///bufnet", Plan: plan, Token: token, Dial: dial, Exec: exec}); err != nil {
		t.Fatal(err)
	}
	if !calledEarly || !waited {
		t.Fatalf("engine called before the start %v, AwaitStart waited for it %v", calledEarly, waited)
	}
}
