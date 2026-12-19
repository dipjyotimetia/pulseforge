package controller

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// A worker that cannot take a binding at start is refused while a quorum
// start is possible, and accepted when every slot is required.
func TestQuorumRefusesOldWorkers(t *testing.T) {
	plan := vuPlan("constant:10/s")
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 3, MinWorkers: 2, StartLead: -1})
	if err := m.Open(operator(), plan); err != nil {
		t.Fatal(err)
	}
	if _, err := registerAs(t, m, plan, "old"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("old worker: %v, want FailedPrecondition", err)
	}
	all := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 3, StartLead: -1})
	if err := all.Open(operator(), plan); err != nil {
		t.Fatal(err)
	}
	if _, err := registerAs(t, all, plan, "old"); err != nil {
		t.Fatalf("old worker without --min-workers: %v", err)
	}
	strict := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 3, MinWorkers: 2, ExecutionID: "xq", Image: "img@sha256:" + strings.Repeat("a", 64)})
	if err := strict.Open(operator(), plan); err == nil {
		t.Fatal("strict execution accepted --min-workers")
	}
}

// End to end over the worker protocol: three slots, two workers come, the
// run starts with them; each runs half of the plan (open-loop shards,
// closed-loop users and data rows over two), not a third, and the verdict
// records the started fleet.
func TestQuorumStartReshards(t *testing.T) {
	op := operator()
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 3, MinWorkers: 2, StartLead: -1})
	plan := vuPlan("constant:10/s", "vus:8")
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	if err := m.Start(op, "demo"); err == nil {
		t.Fatal("started with no worker")
	}
	lis := bufconn.Listen(1 << 20)
	go func() { _ = m.Serve(lis) }()
	t.Cleanup(func() {
		m.Stop()
		_ = lis.Close()
	})
	dial := func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }
	var mu sync.Mutex
	saw := map[string]run.Config{}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for _, sub := range []string{"a", "b"} {
		wg.Go(func() {
			exec := func(_ context.Context, cfg run.Config) (run.Summary, error) {
				mu.Lock()
				saw[sub] = cfg
				mu.Unlock()
				return run.Summary{BundleDir: bundleDir(t)}, nil
			}
			errs <- RunWorker(ctx, WorkerConfig{Addr: "passthrough:///bufnet", Plan: plan, Token: IssueToken(testSecret, RoleWorker, sub), Dial: dial, Exec: exec})
		})
	}
	for m.Progress(time.Now()).Registered < 2 {
		if ctx.Err() != nil {
			t.Fatal("workers never registered")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	shards := map[uint32]bool{}
	for sub, cfg := range saw {
		if cfg.ShardCount != 2 || cfg.VUShardCount != 2 || cfg.DataShardCount != 2 {
			t.Fatalf("%s ran shard %d/%d vu %d/%d data %d/%d, want counts of 2", sub, cfg.ShardID, cfg.ShardCount, cfg.VUShardID, cfg.VUShardCount, cfg.DataShardID, cfg.DataShardCount)
		}
		shards[cfg.ShardID] = true
	}
	if len(saw) != 2 || !shards[0] || !shards[1] {
		t.Fatalf("shards %v", saw)
	}
	if err := m.Finish(op, "demo"); err != nil {
		t.Fatal(err)
	}
	rep, _ := m.Report()
	if !hasPassed(rep.Validity, "workers_started") {
		t.Fatalf("validity %+v: want workers_started", rep.Validity)
	}
	raw, err := os.ReadFile(filepath.Join(m.MergedDir(), "fleet.json"))
	if err != nil || !strings.Contains(string(raw), `"planned_workers": 3`) || !strings.Contains(string(raw), `"started_workers": 2`) {
		t.Fatalf("fleet.json %s %v", raw, err)
	}
}
