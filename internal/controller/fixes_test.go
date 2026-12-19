package controller

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"github.com/dipjyotimetia/typhon/contracts/worker/v0/workerv0connect"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"github.com/dipjyotimetia/typhon/internal/engine/verdict"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func registerAs(t *testing.T, m *Manager, plan *planv0.Plan, sub string) (*workerv0.RegisterResponse, error) {
	t.Helper()
	sum, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	return m.Register(incomingAuth(IssueToken(testSecret, RoleWorker, sub)), &workerv0.RegisterRequest{
		RunId: plan.GetHeader().GetName(), WorkerInstanceId: sub, PlanContentDigest: sum[:],
	})
}

// D7: workers go to scenarios by expected rate, not by head count.
func TestAssignWeightedByRate(t *testing.T) {
	got, err := AssignWeighted(4, []float64{900, 100})
	if err != nil {
		t.Fatal(err)
	}
	per := map[uint32]int{}
	for _, a := range got {
		per[a.ScenarioIndex]++
		if a.ShardCount != uint32(map[uint32]int{0: 3, 1: 1}[a.ScenarioIndex]) {
			t.Fatalf("shard count %+v", a)
		}
	}
	if per[0] != 3 || per[1] != 1 {
		t.Fatalf("workers per scenario %v, want 3 on the 900/s scenario and 1 on the 100/s one", per)
	}
	// Fewer workers than scenarios: the heavy scenario gets a worker of
	// its own and the light ones share the other.
	got, err = AssignWeighted(2, []float64{1, 1, 10})
	if err != nil {
		t.Fatal(err)
	}
	if got[2].WorkerSlot == got[0].WorkerSlot || got[0].WorkerSlot != got[1].WorkerSlot {
		t.Fatalf("assignment %+v", got)
	}

	// Open sizes the split from the plan's workloads.
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 4})
	plan := &planv0.Plan{Header: &planv0.Header{Name: "w", HardEndUnixNano: int64(10 * time.Second)}, Scenarios: []*planv0.Scenario{
		{WorkloadModel: "constant:900/s", InFlightCeiling: 1},
		{WorkloadModel: "constant:100/s", InFlightCeiling: 1},
	}}
	if err := m.Open(operator(), plan); err != nil {
		t.Fatal(err)
	}
	per = map[uint32]int{}
	for _, b := range m.bindings {
		for _, sc := range b.scenarios {
			per[sc]++
		}
	}
	if per[0] != 3 || per[1] != 1 {
		t.Fatalf("Open assigned %v", per)
	}
}

// D2: a worker that never reads commands must not make Pause, Resume or
// Abort fail for the fleet.
func TestCommandsSurviveWorkerThatDoesNotRead(t *testing.T) {
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 2, StartLead: -1})
	op := operator()
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	for _, sub := range []string{"a", "b"} {
		if _, err := registerAs(t, m, plan, sub); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	for i := range 3 * inboxDepth {
		var err error
		if i%2 == 0 {
			err = m.Pause(op, "demo")
		} else {
			err = m.Resume(op, "demo")
		}
		if err != nil {
			t.Fatalf("command %d: %v", i, err)
		}
	}
	// Queued Pause/Resume frames coalesce to the latest.
	if n := m.workers["a"].inbox.len(); n > 2 {
		t.Fatalf("inbox holds %d frames, want start plus the latest state", n)
	}
	// Fill one inbox to the brim with other frames: Abort still goes in.
	for m.workers["b"].inbox.push(stopFrame("filler")) {
	}
	if err := m.Abort(op, "demo"); err != nil {
		t.Fatalf("abort with a full inbox: %v", err)
	}
	if phaseOf(t, m, "demo") != PhaseAborted {
		t.Fatal("not aborted")
	}
}

// D2: a worker whose lease lapsed gets no frames, so its inbox cannot fill.
func TestDeadLeaseWorkerIsSkipped(t *testing.T) {
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 2, StartLead: -1})
	op := operator()
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	for _, sub := range []string{"a", "b"} {
		if _, err := registerAs(t, m, plan, sub); err != nil {
			t.Fatal(err)
		}
	}
	m.Revoke("b")
	before := m.workers["b"].inbox.len()
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	if err := m.Pause(op, "demo"); err != nil {
		t.Fatal(err)
	}
	if got := m.workers["b"].inbox.len(); got != before {
		t.Fatalf("dead worker got %d frames", got-before)
	}
}

// D3: with no expected worker count, a second worker would run the whole
// plan again as shard 0 of 1; it is refused.
func TestNoExpectedCountAdmitsOneWorker(t *testing.T) {
	m := New(Options{Secret: testSecret, Dir: t.TempDir()})
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(operator(), plan); err != nil {
		t.Fatal(err)
	}
	if _, err := registerAs(t, m, plan, "a"); err != nil {
		t.Fatal(err)
	}
	if _, err := registerAs(t, m, plan, "b"); status.Code(err) != codes.ResourceExhausted || !strings.Contains(err.Error(), "--workers") {
		t.Fatalf("second unsharded worker: %v", err)
	}
	// The same worker may register again.
	if _, err := registerAs(t, m, plan, "a"); err != nil {
		t.Fatal(err)
	}
}

// D4: arrivals skipped while paused invalidate the fleet unless allowed.
func TestPausedArrivalsInvalidateFleet(t *testing.T) {
	counters := map[string]uint64{"scheduled": 90, "paused": 10}
	rep := verdict.Report{}
	pausedValidity(&rep, counters, true, false)
	if !rep.Invalid || rep.ExitCode != 2 || len(rep.Validity) != 1 || rep.Validity[0].Signal != "paused_arrival_rate" || rep.Validity[0].Observed != 0.1 {
		t.Fatalf("paused run %+v", rep)
	}
	rep = verdict.Report{}
	pausedValidity(&rep, counters, true, true)
	if rep.Invalid || rep.ExitCode != 0 || !rep.Validity[0].Passed {
		t.Fatalf("allowed pause %+v", rep)
	}
	rep = verdict.Report{}
	pausedValidity(&rep, map[string]uint64{"scheduled": 10}, false, false)
	if rep.Invalid || !rep.Validity[0].Passed {
		t.Fatalf("unpaused run %+v", rep)
	}
}

// A closed-loop (vus) run skips iterations while paused, never arrivals, so
// "paused" stays 0. The pause must still invalidate the fleet: from the
// users' vu_paused_nano, and from the controller's own record of the pause.
func TestPausedClosedLoopRunInvalidatesFleet(t *testing.T) {
	for name, tc := range map[string]struct {
		counters  map[string]uint64
		wasPaused bool
	}{
		"users counted the pause":   {map[string]uint64{"vu_iterations": 300, "vu_paused_nano": uint64(time.Second)}, false},
		"controller paused the run": {map[string]uint64{"vu_iterations": 300}, true},
	} {
		rep := verdict.Report{}
		pausedValidity(&rep, tc.counters, tc.wasPaused, false)
		if !rep.Invalid || rep.ExitCode != 2 || rep.Validity[0].Passed {
			t.Fatalf("%s: paused vus run passed: %+v", name, rep)
		}
		rep = verdict.Report{}
		pausedValidity(&rep, tc.counters, tc.wasPaused, true)
		if rep.Invalid || !rep.Validity[0].Passed {
			t.Fatalf("%s: --allow-pause run invalid: %+v", name, rep)
		}
	}
}

// D1: the lease TTL defaults to a few heartbeats and is configurable.
func TestLeaseTTLConfigurable(t *testing.T) {
	if got := DefaultLeaseTTL(time.Second); got != 5*time.Second {
		t.Fatalf("default %s", got)
	}
	if got := DefaultLeaseTTL(3 * time.Second); got != 9*time.Second {
		t.Fatalf("3x heartbeat %s", got)
	}
	if CheckLeaseTTL(time.Second, time.Second) == nil || CheckLeaseTTL(3*time.Second, time.Second) != nil {
		t.Fatal("CheckLeaseTTL bounds")
	}
	for _, tc := range []struct {
		opt, want time.Duration
	}{{0, 5 * time.Second}, {3 * time.Second, 3 * time.Second}, {time.Millisecond, 2 * time.Second}} {
		m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 1, LeaseTTL: tc.opt})
		plan := testPlan("demo", int64(time.Minute), 1)
		if err := m.Open(operator(), plan); err != nil {
			t.Fatal(err)
		}
		before := time.Now()
		reg, err := registerAs(t, m, plan, "a")
		if err != nil {
			t.Fatal(err)
		}
		ttl := time.Unix(0, reg.GetLeaseExpiryUnixNano()).Sub(before)
		if ttl < tc.want || ttl > tc.want+time.Second {
			t.Fatalf("LeaseTTL %s: lease lasts %s, want %s", tc.opt, ttl, tc.want)
		}
	}
}

// H12: join tokens expire, carry the run's nonce, and cannot register more
// workers than the run expects.
func TestJoinTokenExpiryNonceAndCap(t *testing.T) {
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 2, JoinNonce: "run-nonce"})
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(operator(), plan); err != nil {
		t.Fatal(err)
	}
	sum, _ := canonical.Digest(plan)
	reg := func(tok, id string) error {
		_, err := m.Register(incomingAuth(tok), &workerv0.RegisterRequest{RunId: "demo", WorkerInstanceId: id, PlanContentDigest: sum[:]})
		return err
	}
	hour := time.Now().Add(time.Hour)
	if err := reg(IssueToken(testSecret, RoleJoin, "demo"), "p0"); err == nil {
		t.Fatal("an unscoped (never expiring) join token registered")
	}
	if err := reg(IssueJoinToken(testSecret, "demo", "run-nonce", time.Now().Add(-time.Minute)), "p0"); err == nil {
		t.Fatal("an expired join token registered")
	}
	if err := reg(IssueJoinToken(testSecret, "demo", "old-nonce", hour), "p0"); err == nil {
		t.Fatal("a join token from an earlier run of the same name registered")
	}
	good := IssueJoinToken(testSecret, "demo", "run-nonce", hour)
	for _, id := range []string{"p1", "p2"} {
		if err := reg(good, id); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 10 {
		if err := reg(good, "extra-"+string(rune('a'+i))); status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("join past the expected count: %v", err)
		}
	}
	m.mu.Lock()
	n := len(m.workers)
	m.mu.Unlock()
	if n != 2 {
		t.Fatalf("%d worker records after refused joins, want 2", n)
	}
	// Once a holder's lease is lost, a replacement may take its slot.
	m.Revoke("p1")
	if err := reg(good, "p3"); err != nil {
		t.Fatalf("replacement after a lost lease: %v", err)
	}
}

// H12: short secrets are refused, and a static token may carry an expiry.
func TestSecretLengthAndStaticTokenExpiry(t *testing.T) {
	if err := CheckSecret("short"); err == nil || strings.Contains(err.Error(), "short") {
		t.Fatalf("short secret: %v", err)
	}
	m := New(Options{Secret: "0123456789", Dir: t.TempDir()})
	if err := m.Open(operator(), testPlan("demo", int64(time.Minute), 1)); err == nil {
		t.Fatal("a manager with a 10 byte secret opened")
	}
	tok := IssueScopedToken(testSecret, RoleViewer, "alice", "", time.Now().Add(-time.Second))
	if _, err := ParseToken(testSecret, tok); err == nil {
		t.Fatal("an expired viewer token parsed")
	}
	tok = IssueScopedToken(testSecret, RoleViewer, "alice", "", time.Now().Add(time.Hour))
	if id, err := ParseToken(testSecret, tok); err != nil || id.Subject != "alice" || id.Run != "" {
		t.Fatalf("viewer token %+v %v", id, err)
	}
}

// D8: evidence uploads are admitted a few at a time, before their bodies
// are read.
func TestUploadConcurrencyLimit(t *testing.T) {
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 1, MaxConcurrentUploads: 1})
	if err := m.Open(operator(), testPlan("demo", int64(time.Minute), 1)); err != nil {
		t.Fatal(err)
	}
	var reached atomic.Int64
	release := make(chan struct{})
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		<-release
	})
	srv := httptest.NewServer(m.guardBodies(inner, DefaultMaxUploadBytes))
	t.Cleanup(srv.Close)
	send := func() {
		req, _ := http.NewRequest(http.MethodPost, srv.URL+workerv0connect.WorkerControlUploadEvidenceProcedure, strings.NewReader("x"))
		req.Header.Set("Authorization", "Bearer "+IssueToken(testSecret, RoleWorker, "w"))
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			resp.Body.Close()
		}
	}
	done := make(chan struct{}, 2)
	go func() { send(); done <- struct{}{} }()
	go func() { send(); done <- struct{}{} }()
	deadline := time.Now().Add(5 * time.Second)
	for reached.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	if got := reached.Load(); got != 1 {
		t.Fatalf("%d uploads read at once with a limit of 1", got)
	}
	close(release)
	<-done
	<-done
	if got := reached.Load(); got != 2 {
		t.Fatalf("second upload never ran: %d", got)
	}
}

func TestFleetHonorsDisabledWorkerGates(t *testing.T) {
	gates := verdict.DefaultGates()
	delete(gates, "p99_scheduler_lag")
	failed := map[string]int{"p99_scheduler_lag": 2}
	report := fleetVerdictGates(nil, gates, nil, nil, nil, failed, 0, 0, fleetTolerance{})
	if report.ExitCode != 0 || hasSignal(report.Validity, "p99_scheduler_lag") {
		t.Fatalf("disabled gate returned: %v", report.Validity)
	}
	failed["overload_abort"] = 1
	report = fleetVerdictGates(nil, gates, nil, nil, nil, failed, 0, 0, fleetTolerance{})
	if report.ExitCode != 2 || !hasSignal(report.Validity, "overload_abort") {
		t.Fatal("lost worker abort")
	}
}
