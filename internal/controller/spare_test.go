package controller

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"google.golang.org/grpc/test/bufconn"
)

// N+k: two slots, three workers started as spares. The third waits while
// both slots are held; when a holder dies mid-run the spare takes its slot
// over as soon as the lease lapses, runs that slot's shard and uploads. The
// takeover is a failover in the verdict, as before (ADR-024).
func TestSpareTakesOverFailedSlot(t *testing.T) {
	op := operator()
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 2, LeaseTTL: 3 * time.Second, StartLead: -1})
	plan := vuPlan("constant:10/s")
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	lis := bufconn.Listen(1 << 20)
	go func() { _ = m.Serve(lis) }()
	t.Cleanup(func() {
		m.Stop()
		_ = lis.Close()
	})
	dial := func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	release := make(chan struct{})
	var mu sync.Mutex
	ran := map[string]run.Config{}
	exec := func(name string) ExecFunc {
		return func(ctx context.Context, cfg run.Config) (run.Summary, error) {
			mu.Lock()
			ran[name] = cfg
			mu.Unlock()
			select {
			case <-release:
			case <-ctx.Done():
				return run.Summary{}, ctx.Err()
			}
			return run.Summary{BundleDir: bundleDir(t)}, nil
		}
	}
	start := func(ctx context.Context, name string) <-chan error {
		done := make(chan error, 1)
		go func() {
			done <- RunWorker(ctx, WorkerConfig{Addr: "passthrough:///bufnet", Plan: plan, Token: IssueToken(testSecret, RoleWorker, name), Dial: dial, Exec: exec(name), Spare: true})
		}()
		return done
	}
	deadCtx, kill := context.WithCancel(ctx)
	doneA := start(deadCtx, "a")
	for m.Progress(time.Now()).Registered < 1 {
		time.Sleep(10 * time.Millisecond)
	}
	doneB := start(ctx, "b")
	for m.Progress(time.Now()).Registered < 2 {
		time.Sleep(10 * time.Millisecond)
	}
	doneS := start(ctx, "s")
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)
	mu.Lock()
	_, spareRan := ran["s"]
	shardA := ran["a"].ShardID
	mu.Unlock()
	if spareRan {
		t.Fatal("the spare ran while both slots were held")
	}
	// a dies: its process is gone, its lease will lapse.
	kill()
	<-doneA
	deadline := time.Now().Add(15 * time.Second)
	for {
		_ = m.Tick(time.Now())
		mu.Lock()
		cfg, ok := ran["s"]
		mu.Unlock()
		if ok {
			if cfg.ShardID != shardA || cfg.ShardCount != 2 {
				t.Fatalf("spare ran shard %d/%d, want a's %d/2", cfg.ShardID, cfg.ShardCount, shardA)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the spare never took the failed slot over")
		}
		time.Sleep(50 * time.Millisecond)
	}
	close(release)
	for _, d := range []<-chan error{doneB, doneS} {
		if err := <-d; err != nil {
			t.Fatal(err)
		}
	}
	if err := m.Finish(op, "demo"); err != nil {
		t.Fatal(err)
	}
	rep, _ := m.Report()
	if p := m.Progress(time.Now()); p.Failovers != 1 || p.Uploaded != 2 {
		t.Fatalf("progress %+v", p)
	}
	if !hasFailed(rep.Validity, "worker_failover") {
		t.Fatalf("a spare's takeover must still be judged as a failover: %+v", rep.Validity)
	}
}

// A spare that never gets a slot ends with ErrSpareUnused once the run is
// past its hard end, not with an error after two minutes.
func TestSpareUnusedExitsWhenRunEnds(t *testing.T) {
	op := operator()
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 1, StartLead: -1})
	plan := vuPlan("constant:10/s")
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	lis := bufconn.Listen(1 << 20)
	go func() { _ = m.Serve(lis) }()
	t.Cleanup(func() {
		m.Stop()
		_ = lis.Close()
	})
	dial := func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	release := make(chan struct{})
	holder := make(chan error, 1)
	go func() {
		holder <- RunWorker(ctx, WorkerConfig{Addr: "passthrough:///bufnet", Plan: plan, Token: IssueToken(testSecret, RoleWorker, "a"), Dial: dial, Spare: true,
			Exec: func(context.Context, run.Config) (run.Summary, error) {
				<-release
				return run.Summary{BundleDir: bundleDir(t)}, nil
			}})
	}()
	for m.Progress(time.Now()).Registered < 1 {
		time.Sleep(10 * time.Millisecond)
	}
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	spare := make(chan error, 1)
	go func() {
		spare <- RunWorker(ctx, WorkerConfig{Addr: "passthrough:///bufnet", Plan: plan, Token: IssueToken(testSecret, RoleWorker, "s"), Dial: dial, Spare: true,
			Exec: func(context.Context, run.Config) (run.Summary, error) {
				t.Error("unused spare ran")
				return run.Summary{}, nil
			}})
	}()
	time.Sleep(time.Second)
	close(release)
	if err := <-holder; err != nil {
		t.Fatal(err)
	}
	if err := m.Finish(op, "demo"); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-spare:
		if !errors.Is(err, ErrSpareUnused) {
			t.Fatalf("spare = %v, want ErrSpareUnused", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("spare kept waiting after the run ended")
	}
}
