package controller

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"github.com/dipjyotimetia/typhon/internal/compiler"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"github.com/dipjyotimetia/typhon/internal/sysres"
	"google.golang.org/grpc/test/bufconn"
)

// A worker checks its own share against its open-files limit as soon as
// it registers, so a share that cannot fit is refused before the fleet
// starts, not after it with its evidence missing (M3).
func TestWorkerPreflightShare(t *testing.T) {
	limit := sysres.NoFileLimit()
	if limit == 0 || limit > 1<<30 {
		t.Skip("no finite open-files limit here")
	}
	users := 4 * limit
	path := filepath.Join(t.TempDir(), "plan.yaml")
	src := "name: fd\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n  - name: s\n    users: {count: " +
		strconv.FormatUint(users, 10) + "}\n    steps:\n      - {name: ws, op: websocket, kind: ws_connect, url: 'ws://127.0.0.1:1/'}\n"
	if err := os.WriteFile(path, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, diags, err := compiler.Compile([]string{path}, compiler.Options{})
	if err != nil {
		t.Fatalf("compile: %v %v", err, diags)
	}
	whole := &workerv0.RunBinding{ShardCount: 1, VuShardCount: 1}
	if err := preflightShare(plan, whole, nil); err == nil || !strings.Contains(err.Error(), "open-files limit") {
		t.Fatalf("err %v, want an open-files refusal", err)
	}
	if err := preflightShare(plan, whole, func(c *run.Config) { c.AllowLowFDLimit = true }); err != nil {
		t.Fatalf("--allow-low-fd-limit: %v", err)
	}
	// An eighth of the users on each of eight workers fits.
	share := &workerv0.RunBinding{ShardCount: 8, VuShardId: 3, VuShardCount: 8}
	if err := preflightShare(plan, share, nil); err != nil {
		t.Fatalf("an eighth share: %v", err)
	}
}

// A quorum start re-shards the plan over fewer workers than registered,
// so each share grows: a worker checks the share Start gives it again and
// refuses, before any load, when that no longer fits.
func TestWorkerPreflightsReshardedShare(t *testing.T) {
	limit := sysres.NoFileLimit()
	if limit == 0 || limit > 1<<24 {
		t.Skip("no usable finite open-files limit here")
	}
	path := filepath.Join(t.TempDir(), "plan.yaml")
	users := limit * 12 / 5 // 0.8 of the limit on each of 3, 1.2 on each of 2
	src := "name: demo\nseed: 1\nhardEnd: 30s\nallowHosts: [127.0.0.1]\nscenarios:\n  - name: s\n    users: {count: " +
		strconv.FormatUint(users, 10) + "}\n    steps:\n      - {name: ws, op: websocket, kind: ws_connect, url: 'ws://127.0.0.1:1/'}\n"
	if err := os.WriteFile(path, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, diags, err := compiler.Compile([]string{path}, compiler.Options{})
	if err != nil {
		t.Fatalf("compile: %v %v", err, diags)
	}
	if preflightShare(plan, &workerv0.RunBinding{ShardCount: 3, VuShardCount: 3}, nil) != nil ||
		preflightShare(plan, &workerv0.RunBinding{ShardCount: 2, VuShardCount: 2}, nil) == nil {
		t.Skip("this open-files limit does not separate a third from a half share")
	}
	op := operator()
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 3, MinWorkers: 2, StartLead: -1})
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
	var ran atomic.Int32
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for _, sub := range []string{"a", "b"} {
		wg.Go(func() {
			exec := func(context.Context, run.Config) (run.Summary, error) {
				ran.Add(1)
				return run.Summary{BundleDir: bundleDir(t)}, nil
			}
			errs <- RunWorker(ctx, WorkerConfig{Addr: "passthrough:///bufnet", Plan: plan, Token: IssueToken(testSecret, RoleWorker, sub), Dial: dial, Exec: exec})
		})
	}
	for m.Progress(time.Now()).Registered < 2 {
		if ctx.Err() != nil {
			t.Fatal("workers never registered (the third-share preflight refused?)")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err == nil || !strings.Contains(err.Error(), "re-sharded share") || !strings.Contains(err.Error(), "open-files limit") {
			t.Fatalf("worker: %v, want a re-sharded share refusal", err)
		}
	}
	if ran.Load() != 0 {
		t.Fatalf("%d workers ran load on a share that does not fit", ran.Load())
	}
}
