package controller

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

// A strict worker registers, runs and uploads under the execution id, not
// the plan name, and its bundle commits; the controller's final manifest
// then verifies as the run's verdict.
func TestStrictWorkerEndToEnd(t *testing.T) {
	op := operator()
	dir := t.TempDir()
	const id = "xe2e"
	m := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 1, ExecutionID: id})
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
	go func() {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if m.Progress(time.Now()).Prepared == 1 {
				_ = m.Start(op, id)
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	var saw run.Config
	exec := func(ctx context.Context, cfg run.Config) (run.Summary, error) {
		saw = cfg
		if _, err := cfg.AwaitStart(ctx); err != nil {
			return run.Summary{}, err
		}
		out := t.TempDir()
		write := func(name string, b []byte) {
			if err := os.WriteFile(filepath.Join(out, name), b, 0o644); err != nil {
				t.Error(err)
			}
		}
		counters, _ := proto.Marshal(&evidencev0.Counters{Values: map[string]uint64{"ops.completed": 1, "scheduled": 1, "started": 1}})
		pb, _ := proto.Marshal(cfg.Plan)
		info, _ := json.Marshal(map[string]string{"run_id": cfg.RunID})
		write("counters.pb", counters)
		write("plan.pb", pb)
		write("run.json", info)
		return run.Summary{BundleDir: out}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dial := func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }
	err := RunWorker(ctx, WorkerConfig{Addr: "passthrough:///bufnet", Plan: plan, Token: IssueToken(testSecret, RoleWorker, "w"), Dial: dial, Exec: exec, ExecutionID: id})
	if err != nil {
		t.Fatal(err)
	}
	if saw.RunID != id {
		t.Fatalf("engine run id %q, want the execution id", saw.RunID)
	}
	if err := m.Finish(op, id); err != nil {
		t.Fatal(err)
	}
	res, err := VerifyExecution(filepath.Join(dir, id))
	if err != nil || !res.Committed {
		t.Fatalf("verify: %+v %v", res, err)
	}
	rep, _ := m.Report()
	if res.ExitCode != rep.ExitCode {
		t.Fatalf("verify %d, controller %d", res.ExitCode, rep.ExitCode)
	}
}

func TestStrictWorkerRefusesBadExecutionID(t *testing.T) {
	err := RunWorker(context.Background(), WorkerConfig{Addr: "127.0.0.1:1", Plan: testPlan("demo", int64(time.Minute), 1), Token: "t", ExecutionID: "../x"})
	if err == nil {
		t.Fatal("bad execution id accepted")
	}
}
