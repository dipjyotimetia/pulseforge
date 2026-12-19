package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"github.com/dipjyotimetia/typhon/internal/logging"
	"google.golang.org/grpc/test/bufconn"
)

// syncBuffer is a bytes.Buffer safe for the handler and the test to share.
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

func jsonRecords(t *testing.T, raw string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for line := range strings.SplitSeq(strings.TrimSpace(raw), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("not JSON: %q: %v", line, err)
		}
		out = append(out, rec)
	}
	return out
}

// eventsOf returns the records of one component that carry event,
// keyed by event name.
func eventsOf(recs []map[string]any, component string) map[string][]map[string]any {
	out := map[string][]map[string]any{}
	for _, r := range recs {
		if r["component"] != component {
			continue
		}
		if ev, ok := r["event"].(string); ok {
			out[ev] = append(out[ev], r)
		}
	}
	return out
}

// A whole run logs the controller's and the worker's lifecycle events as
// JSON records with ids in fields, and the worker's token never appears.
func TestLifecycleEventsAreLogged(t *testing.T) {
	var ctlBuf, wrkBuf syncBuffer
	ctlLog := logging.New(logging.Options{Format: logging.FormatJSON, Level: slog.LevelDebug, Writer: &ctlBuf})
	wrkLog := logging.New(logging.Options{Format: logging.FormatJSON, Level: slog.LevelDebug, Writer: &wrkBuf})
	op := operator()
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 1, Logger: ctlLog})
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
			if _, _, _, ok := m.WorkerAssignment("w1"); ok {
				_ = m.Start(op, "demo")
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	token := IssueToken(testSecret, RoleWorker, "w1")
	exec := func(ctx context.Context, cfg run.Config) (run.Summary, error) {
		// As run.Execute does, wait for the start after setup.
		if _, err := cfg.AwaitStart(ctx); err != nil {
			return run.Summary{}, err
		}
		// Long enough for a few heartbeats and the first clock sample.
		time.Sleep(2500 * time.Millisecond)
		return run.Summary{BundleDir: bundleDir(t)}, nil
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	ctx = logging.NewContext(ctx, wrkLog)
	dial := func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }
	if err := RunWorker(ctx, WorkerConfig{Addr: "passthrough:///bufnet", Plan: plan, Token: token, Dial: dial, Exec: exec}); err != nil {
		t.Fatal(err)
	}
	if err := m.Finish(op, "demo"); err != nil {
		t.Fatal(err)
	}

	if testing.Verbose() {
		t.Logf("controller:\n%s\nworker:\n%s", ctlBuf.String(), wrkBuf.String())
	}
	for name, out := range map[string]string{"controller": ctlBuf.String(), "worker": wrkBuf.String()} {
		if strings.Contains(out, token) || strings.Contains(out, token[strings.LastIndexByte(token, ':')+1:]) {
			t.Fatalf("%s log holds the worker token:\n%s", name, out)
		}
		if strings.Contains(out, testSecret) {
			t.Fatalf("%s log holds the secret", name)
		}
	}

	ctl := eventsOf(jsonRecords(t, ctlBuf.String()), "controller")
	for _, ev := range []string{evRunOpened, evWorkerRegistered, evSessionOpened, evHeartbeat, evClockOffset, evRunStarted, evUploadReceived, evRunFinished, evVerdict} {
		recs := ctl[ev]
		if len(recs) == 0 {
			t.Errorf("controller logged no %s event:\n%s", ev, ctlBuf.String())
			continue
		}
		if recs[0]["run_id"] != "demo" {
			t.Errorf("%s has run_id %v", ev, recs[0]["run_id"])
		}
	}
	if r := ctl[evWorkerRegistered]; len(r) > 0 {
		if r[0]["worker_id"] != "w1" || r[0]["msg"] != "worker registered" || r[0]["level"] != "INFO" {
			t.Errorf("registered record %v", r[0])
		}
		if _, ok := r[0]["lease_ttl_ms"].(float64); !ok {
			t.Errorf("lease_ttl_ms is not a number: %v", r[0])
		}
	}
	if r := ctl[evHeartbeat]; len(r) > 0 && r[0]["level"] != "DEBUG" {
		t.Errorf("heartbeats log at debug: %v", r[0])
	}
	if r := ctl[evVerdict]; len(r) > 0 {
		if _, ok := r[0]["journey_fail"].(bool); !ok {
			t.Errorf("verdict record lacks journey_fail: %v", r[0])
		}
		if _, ok := r[0]["exit_code"].(float64); !ok {
			t.Errorf("verdict record %v", r[0])
		}
	}

	wrk := eventsOf(jsonRecords(t, wrkBuf.String()), "worker")
	for _, ev := range []string{evWorkerRegistering, evWorkerRegistered, evWorkerStart, evWorkerShardStart, evClockOffset, evHeartbeatAck, evWorkerShardDone, evUploadSent} {
		recs := wrk[ev]
		if len(recs) == 0 {
			t.Errorf("worker logged no %s event:\n%s", ev, wrkBuf.String())
			continue
		}
		if recs[0]["run_id"] != "demo" || recs[0]["worker_id"] != "w1" {
			t.Errorf("%s ids: %v", ev, recs[0])
		}
	}
}

// Without a logger nothing is logged and nothing breaks; with one at warn
// level, routine events are dropped.
func TestLoggerLevelFilters(t *testing.T) {
	var buf syncBuffer
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), Logger: logging.New(logging.Options{Format: logging.FormatJSON, Level: slog.LevelWarn, Writer: &buf})})
	op := operator()
	if err := m.Open(op, testPlan("demo", int64(time.Second), 1)); err != nil {
		t.Fatal(err)
	}
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	if err := m.Abort(op, "demo"); err != nil {
		t.Fatal(err)
	}
	recs := jsonRecords(t, buf.String())
	if len(recs) != 1 || recs[0]["event"] != evRunAborted || recs[0]["level"] != "WARN" {
		t.Fatalf("records %v", recs)
	}
	quiet := New(Options{Secret: testSecret})
	if err := quiet.Open(op, testPlan("demo", int64(time.Second), 1)); err != nil {
		t.Fatal(err)
	}
}

// A worker whose lease lapses before it uploads is logged as lost; the
// fencing-out of its renewal and the slot's failover are logged too.
func TestLostWorkerAndFailoverAreLogged(t *testing.T) {
	var buf syncBuffer
	now := time.Now()
	clock := func() time.Time { return now }
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 1, Now: clock,
		Logger: logging.New(logging.Options{Format: logging.FormatJSON, Writer: &buf})})
	op := operator()
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	sum, _ := canonical.Digest(plan)
	ctxFor := func(sub string) context.Context {
		return incomingAuth(IssueToken(testSecret, RoleWorker, sub))
	}
	registerReq := func(sub string) *workerv0.RegisterRequest {
		return &workerv0.RegisterRequest{RunId: "demo", WorkerInstanceId: sub, PlanContentDigest: sum[:]}
	}
	reg, err := m.Register(ctxFor("a"), registerReq("a"))
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Minute)
	m.ExpireDue(now)
	if _, err := m.Renew("a", reg.GetFencingToken(), now); err == nil {
		t.Fatal("renew after expiry should fail")
	}
	if _, err := m.Register(ctxFor("b"), registerReq("b")); err != nil {
		t.Fatal(err)
	}
	ev := eventsOf(jsonRecords(t, buf.String()), "controller")
	if r := ev[evWorkerLost]; len(r) != 1 || r[0]["worker_id"] != "a" || r[0]["level"] != "WARN" {
		t.Errorf("worker.lost %v\n%s", r, buf.String())
	}
	if r := ev[evFailover]; len(r) != 1 || r[0]["worker_id"] != "b" || r[0]["previous_worker_id"] != "a" {
		t.Errorf("failover %v", r)
	}
}
