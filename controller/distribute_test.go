package controller

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	workerv0 "github.com/dipjyotimetia/pulseforge/contracts/worker/v0"
	"github.com/dipjyotimetia/pulseforge/engine/bundle"
	"github.com/dipjyotimetia/pulseforge/engine/run"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

func TestRunWorkersFollowAssignment(t *testing.T) {
	op := operator()
	dir := t.TempDir()
	m := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 3})
	plan := testPlan("demo", int64(2*time.Second), 1, 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	lis := bufconn.Listen(1 << 20)
	go func() { _ = m.Serve(lis) }()
	t.Cleanup(func() {
		m.Stop()
		_ = lis.Close()
	})
	want, err := Assign(3, 2)
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var got []run.Config
	exec := func(ctx context.Context, cfg run.Config) (run.Summary, error) {
		mu.Lock()
		got = append(got, cfg)
		mu.Unlock()
		bundle, err := os.MkdirTemp("", "pulseforge-assign-*")
		if err != nil {
			return run.Summary{}, err
		}
		if err := os.WriteFile(filepath.Join(bundle, "note.txt"), []byte("hi"), 0o644); err != nil {
			return run.Summary{}, err
		}
		return run.Summary{BundleDir: bundle}, nil
	}
	var wg sync.WaitGroup
	errCh := make(chan error, 3)
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			token := IssueToken(testSecret, RoleWorker, fmt.Sprintf("w%d", i))
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			ctx = WithDialer(ctx, func(ctx context.Context, _ string) (net.Conn, error) {
				return lis.DialContext(ctx)
			})
			if err := RunWorker(ctx, "passthrough:///bufnet", plan, token, nil, 9, 9, exec); err != nil {
				errCh <- err
			}
		}(i)
	}
	waitAssignments(t, m, "w0", "w1", "w2")
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("runs %d", len(got))
	}
	seen := map[string]int{}
	for _, cfg := range got {
		if cfg.HardEnd != 2*time.Second {
			t.Fatalf("hard end %s", cfg.HardEnd)
		}
		if len(cfg.Scenarios) != 1 {
			t.Fatalf("scenarios %+v", cfg.Scenarios)
		}
		seen[fmt.Sprintf("%d/%d/%d", cfg.Scenarios[0], cfg.ShardID, cfg.ShardCount)]++
	}
	for _, a := range want {
		key := fmt.Sprintf("%d/%d/%d", a.ScenarioIndex, a.ShardID, a.ShardCount)
		if seen[key] != 1 {
			t.Fatalf("missing %s in %+v", key, seen)
		}
	}
}

func TestRunWorkerScenarioAllowlist(t *testing.T) {
	op := operator()
	dir := t.TempDir()
	m := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 2})
	plan := testPlan("demo", int64(2*time.Second), 1, 1, 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	lis := bufconn.Listen(1 << 20)
	go func() { _ = m.Serve(lis) }()
	t.Cleanup(func() {
		m.Stop()
		_ = lis.Close()
	})
	var mu sync.Mutex
	var got []run.Config
	exec := func(ctx context.Context, cfg run.Config) (run.Summary, error) {
		mu.Lock()
		got = append(got, cfg)
		mu.Unlock()
		bundle, err := os.MkdirTemp("", "pulseforge-allow-*")
		if err != nil {
			return run.Summary{}, err
		}
		_ = os.WriteFile(filepath.Join(bundle, "note.txt"), []byte("hi"), 0o644)
		return run.Summary{BundleDir: bundle}, nil
	}
	var wg sync.WaitGroup
	errCh := make(chan error, 2)
	for _, subject := range []string{"a", "b"} {
		wg.Add(1)
		subject := subject
		go func() {
			defer wg.Done()
			token := IssueToken(testSecret, RoleWorker, subject)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			ctx = WithDialer(ctx, func(ctx context.Context, _ string) (net.Conn, error) {
				return lis.DialContext(ctx)
			})
			if err := RunWorker(ctx, "passthrough:///bufnet", plan, token, nil, 4, 4, exec); err != nil {
				errCh <- err
			}
		}()
	}
	waitAssignments(t, m, "a", "b")
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("runs %d", len(got))
	}
	seen := map[uint32]int{}
	for _, cfg := range got {
		if cfg.ShardID != 0 || cfg.ShardCount != 1 || cfg.HardEnd != 2*time.Second {
			t.Fatalf("cfg shard %d/%d hard %s scenarios %+v", cfg.ShardID, cfg.ShardCount, cfg.HardEnd, cfg.Scenarios)
		}
		for _, sc := range cfg.Scenarios {
			seen[sc]++
		}
	}
	if seen[0] != 1 || seen[1] != 1 || seen[2] != 1 {
		t.Fatalf("scenarios %+v", seen)
	}
}

func TestMergeUploadedBundles(t *testing.T) {
	op := operator()
	dir := t.TempDir()
	m := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 2})
	plan := testPlan("demo", int64(time.Second), 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"w1", "w2"} {
		tok := IssueToken(testSecret, RoleWorker, id)
		if _, err := m.Register(incomingAuth(tok), &workerv0.RegisterRequest{
			RunId: "demo", WorkerInstanceId: id, PlanContentDigest: sum[:],
		}); err != nil {
			t.Fatal(err)
		}
	}
	upload(t, m, "w1", 2, 2_000_000)
	upload(t, m, "w2", 3, 8_000_000)

	merged := filepath.Join(dir, "demo", "merged")
	counters := readCountersFile(t, filepath.Join(merged, "counters.pb"))
	if counters["ops.completed"] != 5 {
		t.Fatalf("counters %+v", counters)
	}
	h := readHistFile(t, filepath.Join(merged, "histograms", "lat.pb"))
	if h.TotalCount() != 2 {
		t.Fatalf("histogram count %d", h.TotalCount())
	}
	if _, err := os.Stat(filepath.Join(dir, "demo", "workers", "w1", "bundle.bin")); err != nil {
		t.Fatal(err)
	}
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	if err := m.Finish(op, "demo"); err != nil {
		t.Fatal(err)
	}
	if phaseOf(t, m, "demo") != PhaseCompleted {
		t.Fatalf("phase %s", phaseOf(t, m, "demo"))
	}
	counters = readCountersFile(t, filepath.Join(merged, "counters.pb"))
	if counters["ops.completed"] != 5 {
		t.Fatalf("counters after finish %+v", counters)
	}
}

func waitAssignments(t *testing.T, m *Manager, ids ...string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ready := true
		for _, id := range ids {
			if _, _, _, ok := m.WorkerAssignment(id); !ok {
				ready = false
				break
			}
		}
		if ready {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("workers did not register")
}

func upload(t *testing.T, m *Manager, worker string, completed uint64, sample int64) {
	t.Helper()
	h := iev.NewLatencyHistogram()
	if err := h.RecordValue(sample); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "bundle")
	if err := bundle.Write(out, bundle.Files{
		RunID:      "demo",
		Plan:       &planv0.Plan{Header: &planv0.Header{Name: "demo"}},
		Counters:   map[string]uint64{"ops.completed": completed},
		Histograms: map[string]*hdr.Histogram{"lat": h},
		Journeys:   &evidencev0.JourneyOutcomes{JourneysCompleted: completed},
	}); err != nil {
		t.Fatal(err)
	}
	body, err := zipDir(out)
	if err != nil {
		t.Fatal(err)
	}
	tok := IssueToken(testSecret, RoleWorker, worker)
	resp, err := m.UploadEvidence(incomingAuth(tok), &workerv0.UploadEvidenceRequest{
		RunId:    "demo",
		WorkerId: worker,
		Payload:  &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: body},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp == nil || !resp.GetAccepted() {
		t.Fatalf("upload %+v", resp)
	}
}

func readCountersFile(t *testing.T, path string) map[string]uint64 {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var msg evidencev0.Counters
	if err := proto.Unmarshal(body, &msg); err != nil {
		t.Fatal(err)
	}
	return msg.GetValues()
}

func readHistFile(t *testing.T, path string) *hdr.Histogram {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var msg evidencev0.Histogram
	if err := proto.Unmarshal(body, &msg); err != nil {
		t.Fatal(err)
	}
	h, err := iev.Decompress(msg.GetHdrCompressed())
	if err != nil {
		t.Fatal(err)
	}
	return h
}
