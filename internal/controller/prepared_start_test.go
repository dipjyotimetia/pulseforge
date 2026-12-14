package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"github.com/dipjyotimetia/typhon/internal/compiler"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"google.golang.org/grpc/test/bufconn"
)

func TestStrictPreparedFenceDoesNotFollowAReplacement(t *testing.T) {
	r := newStrictRun(t, t.TempDir(), "xprepared", 1)
	r.register("old")
	old := r.fence["old"]
	lapse(r.m, "old")
	r.register("fresh", true)
	m := r.m
	m.mu.Lock()
	w := m.workers["fresh"]
	m.notePreparedLocked(w, w.sessGen, r.fence["fresh"], &workerv0.WorkerHeartbeat{ClockMeasured: true, PreparedFencingToken: old})
	m.notePreparedLocked(w, w.sessGen, r.fence["fresh"], &workerv0.WorkerHeartbeat{PreparedFencingToken: r.fence["fresh"]})
	m.mu.Unlock()
	if p := m.Progress(time.Now()); p.Registered != 1 || p.Prepared != 0 {
		t.Fatalf("stale or unmeasured readiness: %+v", p)
	}
	if err := m.Start(operator(), r.id); err == nil {
		t.Fatal("unprepared replacement permitted Start")
	}
	if _, err := os.Stat(r.path(startIntentFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unprepared replacement wrote intent: %v", err)
	}
	m.mu.Lock()
	m.notePreparedLocked(w, w.sessGen, r.fence["fresh"], &workerv0.WorkerHeartbeat{ClockMeasured: true, PreparedFencingToken: r.fence["fresh"]})
	m.mu.Unlock()
	if status := m.Status(time.Now()); status.GetSlotsPrepared() != 1 {
		t.Fatalf("prepared slot not exposed in status: %v", status)
	}
	if err := m.Start(operator(), r.id); err != nil {
		t.Fatal(err)
	}
}

// A real worker and engine, with setup stalled in one slot and HTTP confined
// to the test's loopback server. A slow or failed setup cannot start traffic.
func TestStrictPreparedBarrierWithRealEngine(t *testing.T) {
	for _, failSetup := range []bool{false, true} {
		t.Run(fmt.Sprint("setup_failure_", failSetup), func(t *testing.T) {
			var calls atomic.Int64
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				calls.Add(1)
				w.WriteHeader(http.StatusOK)
			}))
			defer target.Close()
			scenario := filepath.Join(t.TempDir(), "strict.yaml")
			yaml := "name: prepared\nhardEnd: 600ms\nallowHosts: [127.0.0.1]\nhooks:\n  setup: [warm]\nscenarios:\n" +
				"  - name: ping\n    workload: constant:10/s\n    overload: Drop\n    inFlight: 4\n    slots: 1\n    steps:\n" +
				"      - name: get\n        op: http\n        kind: get\n        url: " + target.URL + "/\n      - end: true\n"
			if err := os.WriteFile(scenario, []byte(yaml), 0o600); err != nil {
				t.Fatal(err)
			}
			plan, diags, err := compiler.Compile([]string{scenario}, compiler.Options{})
			if err != nil {
				t.Fatalf("compile: %v, %v", err, diags)
			}
			const id = "xbarrier"
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
			defer cancel()
			m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 2, ExecutionID: id})
			if err := m.Open(operator(), plan); err != nil {
				t.Fatal(err)
			}
			lis := bufconn.Listen(1 << 20)
			go func() { _ = m.Serve(lis) }()
			defer func() { m.Stop(); _ = lis.Close() }()
			dial := func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }
			warm, release := make(chan struct{}), make(chan struct{})
			fast, slow := make(chan error, 1), make(chan error, 1)
			for sub, done := range map[string]chan error{"fast": fast, "slow": slow} {
				go func(sub string, done chan<- error) {
					done <- RunWorker(ctx, WorkerConfig{
						Addr: "passthrough:///bufnet", Plan: plan, Token: IssueToken(testSecret, RoleWorker, sub), Dial: dial, ExecutionID: id,
						Tune: func(cfg *run.Config) {
							cfg.Hook = func(ctx context.Context, name string) error {
								if sub == "slow" && name == "warm" {
									close(warm)
									select {
									case <-release:
										if failSetup {
											return errors.New("fixture setup failed")
										}
									case <-ctx.Done():
										return ctx.Err()
									}
								}
								return nil
							}
						},
					})
				}(sub, done)
			}
			select {
			case <-warm:
			case <-ctx.Done():
				t.Fatal("slow adapter never reached preparation")
			}
			waitForPrepared(t, ctx, m, 1)
			if err := m.Start(operator(), id); err == nil || calls.Load() != 0 {
				t.Fatalf("stalled preparation allowed an early start: %v, %d calls", err, calls.Load())
			}
			close(release)
			if failSetup {
				if err := <-slow; err == nil || !strings.Contains(err.Error(), "fixture setup failed") {
					t.Fatalf("failed setup: %v", err)
				}
				if err := m.Start(operator(), id); err == nil {
					t.Fatal("failed setup permitted Start")
				}
				if err := m.Abort(operator(), id); err != nil {
					t.Fatal(err)
				}
				if err := <-fast; err == nil || calls.Load() != 0 {
					t.Fatalf("peer did not fail closed: %v, %d calls", err, calls.Load())
				}
				if res, err := VerifyExecution(m.execDir()); err != nil || res.ExitCode != 3 {
					t.Fatalf("setup failure was not classified as pre-start: %+v %v", res, err)
				}
				return
			}
			waitForPrepared(t, ctx, m, 2)
			if calls.Load() != 0 {
				t.Fatal("prepared workers sent load before Start")
			}
			if err := m.Start(operator(), id); err != nil {
				t.Fatal(err)
			}
			if calls.Load() != 0 {
				t.Fatal("workers ignored the future start instant")
			}
			for _, ch := range []chan error{fast, slow} {
				if err := <-ch; err != nil {
					t.Fatal(err)
				}
			}
			if calls.Load() == 0 || m.Progress(time.Now()).Uploaded != 2 {
				t.Fatalf("started run produced no traffic or incomplete uploads: %d %+v", calls.Load(), m.Progress(time.Now()))
			}
			if err := m.Finish(operator(), id); err != nil {
				t.Fatal(err)
			}
			if res, err := VerifyExecution(m.execDir()); err != nil || !res.Committed {
				t.Fatalf("final evidence: %+v %v", res, err)
			}
			intentPath := filepath.Join(m.execDir(), startIntentFile)
			raw, err := os.ReadFile(intentPath)
			if err != nil {
				t.Fatal(err)
			}
			var intent startIntent
			if err := json.Unmarshal(raw, &intent); err != nil || len(intent.PreparedRoster) != 2 {
				t.Fatalf("missing sealed roster: %+v %v", intent, err)
			}
			intent.PreparedRoster[0].Fence++
			raw, err = json.Marshal(intent)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(intentPath, raw, 0o600); err != nil {
				t.Fatal(err)
			}
			if res, err := VerifyExecution(m.execDir()); err != nil || res.ExitCode != 2 || res.Committed {
				t.Fatalf("conflicting roster still verified: %+v %v", res, err)
			}

		})
	}
}

func waitForPrepared(t *testing.T, ctx context.Context, m *Manager, want int) {
	t.Helper()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		if p := m.Progress(time.Now()); p.Prepared == want {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("want %d prepared: %+v", want, m.Progress(time.Now()))
		case <-tick.C:
		}
	}
}

func TestStrictCommittedRosterRejectsFreshGrant(t *testing.T) {
	r := newStrictRun(t, t.TempDir(), "xgrant", 1)
	r.register("a")
	if err := r.m.Start(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	if _, err := r.m.Register(incomingAuth(IssueToken(testSecret, RoleWorker, "a")), &workerv0.RegisterRequest{
		RunId: r.id, WorkerInstanceId: "a", PlanContentDigest: r.sum,
	}); err == nil {
		t.Fatal("registration changed a committed slot grant")
	}
	up, err := r.upload("a", r.bundle(1))
	if err != nil || !up.GetAccepted() {
		t.Fatalf("original grant was invalidated: %+v %v", up, err)
	}
}

func TestDistributedControllerRejectsAbsoluteHardEndBeforeAdmission(t *testing.T) {
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 1, ExecutionID: "xabsolute"})
	if err := m.Open(operator(), testPlan("deadline", time.Now().Add(time.Minute).UnixNano(), 1)); err == nil {
		t.Fatal("accepted a wall deadline as a distributed duration")
	}
	if _, err := os.Stat(m.execDir()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("bad deadline produced an admission: %v", err)
	}
}

func TestStrictWorkerRefusesLateStartFrame(t *testing.T) {
	s := &workerSession{ctl: newRunControl()}
	now := time.Now()
	if _, err := s.waitWindow(t.Context(), &workerv0.StartScenario{
		ScheduledStartUnixNano: now.Add(-time.Millisecond).UnixNano(),
		HardEndUnixNano:        now.Add(time.Second).UnixNano(),
	}, true); err == nil {
		t.Fatal("strict worker accepted a late Start frame")
	}
}

func TestStrictIntentDoesNotAllowAChangedPreparedRoster(t *testing.T) {
	r := newStrictRun(t, t.TempDir(), "xrosterchange", 1)
	r.register("first")
	link := linkFile
	t.Cleanup(func() { linkFile = link })
	linkFile = func(old, new string) error {
		if filepath.Base(new) == startIntentFile {
			lapse(r.m, "first")
			r.register("second")
		}
		return link(old, new)
	}
	if err := r.m.Start(operator(), r.id); err == nil || !strings.Contains(err.Error(), "roster changed") {
		t.Fatalf("roster change during commit: %v", err)
	}
	linkFile = link
	if err := r.m.Start(operator(), r.id); err == nil || !strings.Contains(err.Error(), "already has a start intent") {
		t.Fatalf("a second Start after a durable intent was allowed: %v", err)
	}
	if res, err := VerifyExecution(r.path()); err != nil || res.ExitCode != 2 {
		t.Fatalf("durable intent without committed result: %+v %v", res, err)
	}
}
