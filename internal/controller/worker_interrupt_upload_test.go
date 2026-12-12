package controller

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/engine/run"
	"google.golang.org/grpc/test/bufconn"
)

// A worker process that gets SIGINT/SIGTERM mid-run (a pod eviction, a
// `kill`) stops its load and the engine still writes the shard's evidence,
// judged interrupted, as `run` does. That evidence must still reach the
// controller while the lease is live; uploading it under the already
// cancelled process context fails at once, so the load the worker sent is
// never merged.
func TestInterruptedWorkerStillUploads(t *testing.T) {
	op := operator()
	m := New(Options{Secret: testSecret, Dir: t.TempDir()})
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	lis := bufconn.Listen(1 << 20)
	go func() { _ = m.Serve(lis) }()
	t.Cleanup(func() {
		m.Stop()
		_ = lis.Close()
	})
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	// procCtx is the worker process's signal context.
	procCtx, interrupt := context.WithCancel(t.Context())
	defer interrupt()
	dir := bundleDir(t)
	exec := func(ctx context.Context, _ run.Config) (run.Summary, error) {
		interrupt() // the signal arrives mid-run
		<-ctx.Done()
		// run.Execute writes the bundle of an interrupted run and returns it.
		return run.Summary{BundleDir: dir, ExitCode: 2}, nil
	}
	done := make(chan error, 1)
	go func() {
		done <- RunWorker(procCtx, WorkerConfig{
			Addr:  "passthrough:///bufnet",
			Plan:  plan,
			Token: IssueToken(testSecret, RoleWorker, "w"),
			Dial:  func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) },
			Exec:  exec,
		})
	}()
	var werr error
	select {
	case werr = <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("worker did not return")
	}
	m.mu.Lock()
	uploads := len(m.bundles)
	m.mu.Unlock()
	if uploads != 1 {
		t.Fatalf("interrupted worker's evidence was not uploaded (%d uploads; worker: %v)", uploads, werr)
	}
}
