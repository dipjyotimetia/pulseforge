package controller

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

// strictBundleExec is an exec that waits for the prepared start, runs
// until the hard end (it stands for load), notes whether its load was
// cut short, and writes a strict bundle.
func strictBundleExec(t *testing.T, cut *atomic.Int32) ExecFunc {
	return func(ctx context.Context, cfg run.Config) (run.Summary, error) {
		window, err := cfg.AwaitStart(ctx)
		if err != nil {
			return run.Summary{}, err
		}
		select {
		case <-time.After(time.Until(time.Unix(0, window.HardEndUnixNano))):
		case <-ctx.Done():
			cut.Add(1)
		}
		out := t.TempDir()
		counters, _ := proto.Marshal(&evidencev0.Counters{Values: map[string]uint64{"ops.completed": 1, "scheduled": 1, "started": 1}})
		pb, _ := proto.Marshal(cfg.Plan)
		info, _ := json.Marshal(map[string]string{"run_id": cfg.RunID})
		for name, b := range map[string][]byte{"counters.pb": counters, "plan.pb": pb, "run.json": info} {
			if err := os.WriteFile(filepath.Join(out, name), b, 0o644); err != nil {
				return run.Summary{}, err
			}
		}
		return run.Summary{BundleDir: out}, nil
	}
}

// The controller of a resumable strict execution is killed mid-run and a
// new one is started on the same evidence directory: it rehydrates the
// run from the journal, the workers keep their load through the outage
// (autonomous until the hard end), reconnect, upload to the new
// controller, and the execution finishes with complete evidence and the
// outage on record.
func TestStrictControllerRestartResumes(t *testing.T) {
	op := operator()
	dir := t.TempDir()
	const id = "xresume"
	plan := testPlan("demo", int64(5*time.Second), 1, 1)
	newMgr := func() *Manager {
		return New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 2, ExecutionID: id, Resume: true})
	}
	var cur atomic.Pointer[bufconn.Listener]
	serve := func(m *Manager) *bufconn.Listener {
		lis := bufconn.Listen(1 << 20)
		cur.Store(lis)
		go func() { _ = m.Serve(lis) }()
		return lis
	}
	a := newMgr()
	if err := a.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	lisA := serve(a)
	go func() {
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			if a.Progress(time.Now()).Prepared == 2 {
				_ = a.Start(op, id)
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	dial := func(ctx context.Context, _ string) (net.Conn, error) { return cur.Load().DialContext(ctx) }
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	var cut atomic.Int32
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for _, w := range []string{"w1", "w2"} {
		wg.Go(func() {
			errs <- RunWorker(ctx, WorkerConfig{Addr: "passthrough:///bufnet", Plan: plan, Token: IssueToken(testSecret, RoleWorker, w), Dial: dial, Exec: strictBundleExec(t, &cut), ExecutionID: id})
		})
	}
	// Let the run start and run a while, then kill the controller.
	for a.Progress(time.Now()).Phase != PhaseRunning {
		if ctx.Err() != nil {
			t.Fatal("run never started")
		}
		time.Sleep(10 * time.Millisecond)
	}
	for range 5 {
		_ = a.Tick(time.Now())
		time.Sleep(500 * time.Millisecond)
	}
	a.Stop()
	_ = lisA.Close()
	// The outage outlasts the workers' lease TTL (5s).
	time.Sleep(6 * time.Second)
	b := newMgr()
	if err := b.Open(op, plan); err != nil {
		t.Fatalf("resume: %v", err)
	}
	lisB := serve(b)
	t.Cleanup(func() {
		b.Stop()
		_ = lisB.Close()
	})
	tickCtx, stopTick := context.WithCancel(ctx)
	defer stopTick()
	go func() {
		for tickCtx.Err() == nil {
			_ = b.Tick(time.Now())
			time.Sleep(100 * time.Millisecond)
		}
	}()
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("worker: %v", err)
		}
	}
	if n := cut.Load(); n != 0 {
		t.Fatalf("%d workers' load was cut by the outage", n)
	}
	if err := b.Finish(op, id); err != nil {
		t.Fatal(err)
	}
	rep, _ := b.Report()
	if rep.ExitCode != 0 || !hasPassed(rep.Validity, "controller_outage_seconds") {
		t.Fatalf("verdict exit %d validity %+v", rep.ExitCode, rep.Validity)
	}
	res, err := VerifyExecution(filepath.Join(dir, id))
	if err != nil || !res.Committed || res.ExitCode != 0 {
		t.Fatalf("collect: %+v %v", res, err)
	}
	if _, err := os.Stat(filepath.Join(dir, id, "resume-001.json")); err != nil {
		t.Fatalf("outage not journaled: %v", err)
	}
}

// A second controller without --resume, or for an execution that never
// started, refuses it.
func TestStrictResumeRefusals(t *testing.T) {
	op := operator()
	dir := t.TempDir()
	plan := testPlan("demo", int64(time.Minute), 1)
	a := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 1, ExecutionID: "xr", Resume: true})
	if err := a.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	if err := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 1, ExecutionID: "xr"}).Open(op, plan); err == nil {
		t.Fatal("admitted twice without --resume")
	}
	if err := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 1, ExecutionID: "xr", Resume: true}).Open(op, plan); err == nil {
		t.Fatal("resumed an execution that never started")
	}
	other := testPlan("other", int64(time.Minute), 1)
	if err := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 1, ExecutionID: "xr", Resume: true}).Open(op, other); err == nil {
		t.Fatal("resumed with another plan")
	}
}
