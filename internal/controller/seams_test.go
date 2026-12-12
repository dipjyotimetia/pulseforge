package controller

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	workerv0 "github.com/dipjyotimetia/pulseforge/contracts/worker/v0"
	"github.com/dipjyotimetia/pulseforge/contracts/worker/v0/workerv0connect"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
	"github.com/dipjyotimetia/pulseforge/internal/engine/run"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// fakeClock is a controller clock that moves only when told to.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Unix(1_800_000_000, 0)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// With an injected clock a dead worker's slot fails over, and the merged
// window is cut at the hard end, without sleeping or reaching into leases.
func TestManagerClockDrivesLeasesAndWindow(t *testing.T) {
	clk := newFakeClock()
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 2, StartLead: -1, LeaseTTL: 5 * time.Second, Now: clk.Now})
	f := &fleet{t: t, m: m}
	plan := testPlan("demo", int64(time.Minute), 1, 1)
	if err := m.Open(operator(), plan); err != nil {
		t.Fatal(err)
	}
	f.sum = digestOf(t, plan)
	a, err := f.register("a")
	if err != nil {
		t.Fatal(err)
	}
	b, err := f.register("b")
	if err != nil {
		t.Fatal(err)
	}
	if want := clk.Now().Add(5 * time.Second).UnixNano(); a.GetLeaseExpiryUnixNano() != want {
		t.Fatalf("lease expiry %d, want %d", a.GetLeaseExpiryUnixNano(), want)
	}
	if err := m.Start(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	if up := f.upload("b", b.GetFencingToken(), fakeBundle{counters: map[string]uint64{"scheduled": 1}}); !up.GetAccepted() {
		t.Fatalf("b upload %+v", up)
	}
	if _, err := f.register("c"); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("c while a is live: %v", err)
	}
	clk.Advance(6 * time.Second)
	c, err := f.register("c")
	if err != nil {
		t.Fatalf("c after a's lease lapsed: %v", err)
	}
	if c.GetBinding().GetScenarioIndex() != a.GetBinding().GetScenarioIndex() {
		t.Fatalf("c binding %v, want a's %v", c.GetBinding(), a.GetBinding())
	}
	if up := f.upload("c", c.GetFencingToken(), fakeBundle{counters: map[string]uint64{"scheduled": 1}}); !up.GetAccepted() {
		t.Fatalf("c upload %+v", up)
	}
	clk.Advance(2 * time.Minute)
	if err := m.Finish(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, span := m.MergedJourneys(); span != time.Minute {
		t.Fatalf("merged span %s, want the 1m hard end", span)
	}
}

// Register refuses a worker while a Finish is merging, as it would once
// the run is finalizing.
func TestRegisterRefusedWhileFinishing(t *testing.T) {
	f := newFleet(t, testPlan("demo", int64(time.Minute), 1), 2)
	if _, err := f.register("a"); err != nil {
		t.Fatal(err)
	}
	f.m.mu.Lock()
	f.m.finishing = true
	f.m.mu.Unlock()
	if _, err := f.register("b"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("register while finishing: %v", err)
	}
}

// Finish racing Abort and status reads ends in exactly one of the two
// outcomes, with the verdict present only after a completed Finish.
func TestFinishRacesAbort(t *testing.T) {
	for range 20 {
		m := New(Options{Secret: testSecret, Dir: t.TempDir()})
		op := operator()
		if err := m.Open(op, testPlan("demo", int64(time.Minute), 1)); err != nil {
			t.Fatal(err)
		}
		if err := m.Start(op, "demo"); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		var finishErr, abortErr error
		wg.Go(func() { finishErr = m.Finish(op, "demo") })
		wg.Go(func() { abortErr = m.Abort(op, "demo") })
		wg.Go(func() { _ = m.Status(time.Now()) })
		wg.Wait()
		_, hasReport := m.Report()
		switch ph := phaseOf(t, m, "demo"); {
		case ph == PhaseCompleted && finishErr == nil && errors.Is(abortErr, ErrIllegalTransition) && hasReport:
		case ph == PhaseAborted && abortErr == nil && errors.Is(finishErr, ErrIllegalTransition) && !hasReport:
		default:
			t.Fatalf("phase %s finish %v abort %v report %v", ph, finishErr, abortErr, hasReport)
		}
	}
}

// The engine version given in Options lands in the merged run.json, and
// the one given to RunWorker reaches Register.
func TestEngineVersionReachesRegisterAndRunJSON(t *testing.T) {
	op := operator()
	dir := t.TempDir()
	m := New(Options{Secret: testSecret, Dir: dir, EngineVersion: "ctl-1.2.3"})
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
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	exec := func(context.Context, run.Config) (run.Summary, error) {
		return run.Summary{BundleDir: bundleDir(t)}, nil
	}
	if err := RunWorker(ctx, WorkerConfig{
		Addr:          "passthrough:///bufnet",
		Plan:          plan,
		Token:         IssueToken(testSecret, RoleWorker, "w"),
		EngineVersion: "wrk-9.9.9",
		Dial:          func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) },
		Exec:          exec,
	}); err != nil {
		t.Fatal(err)
	}
	m.mu.Lock()
	got := m.fleetVersion
	m.mu.Unlock()
	if got != "wrk-9.9.9" {
		t.Fatalf("fleet version %q", got)
	}
	if err := m.Finish(op, "demo"); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "demo", "merged", "run.json"))
	if err != nil {
		t.Fatal(err)
	}
	var info map[string]any
	if err := json.Unmarshal(raw, &info); err != nil {
		t.Fatal(err)
	}
	if info["pulseforge_version"] != "ctl-1.2.3" {
		t.Fatalf("run.json %s", raw)
	}
}

func TestRetryPolicyNext(t *testing.T) {
	p := retryPolicy{first: 250 * time.Millisecond, growBelow: 5 * time.Second}
	cases := []struct{ in, want time.Duration }{
		{250 * time.Millisecond, 500 * time.Millisecond},
		{4 * time.Second, 8 * time.Second},
		{5 * time.Second, 5 * time.Second},
		{8 * time.Second, 8 * time.Second},
	}
	for _, tc := range cases {
		if got := p.next(tc.in); got != tc.want {
			t.Errorf("next(%s) = %s, want %s", tc.in, got, tc.want)
		}
	}
}

// stubClient answers Register and UploadEvidence with err, counting calls.
type stubClient struct {
	workerv0connect.WorkerControlClient
	err   error
	calls int
}

func (s *stubClient) Register(context.Context, *workerv0.RegisterRequest) (*workerv0.RegisterResponse, error) {
	s.calls++
	return nil, s.err
}

func (s *stubClient) UploadEvidence(context.Context, *workerv0.UploadEvidenceRequest) (*workerv0.UploadEvidenceResponse, error) {
	s.calls++
	return nil, s.err
}

func TestRetryLoops(t *testing.T) {
	quick := retryPolicy{giveUpAfter: 50 * time.Millisecond, first: time.Millisecond, growBelow: 4 * time.Millisecond}
	cases := []struct {
		name      string
		err       error
		wantRetry bool
	}{
		{"unavailable is retried", connect.NewError(connect.CodeUnavailable, "down"), true},
		{"permission denied is not", connect.NewError(connect.CodePermissionDenied, "no"), false},
	}
	for _, tc := range cases {
		t.Run("register "+tc.name, func(t *testing.T) {
			c := &stubClient{err: tc.err}
			if _, err := registerWithRetry(t.Context(), c, nil, quick, &workerv0.RegisterRequest{}); connect.CodeOf(err) != connect.CodeOf(tc.err) {
				t.Fatalf("err %v", err)
			}
			if (c.calls > 1) != tc.wantRetry {
				t.Fatalf("%d calls", c.calls)
			}
		})
		t.Run("upload "+tc.name, func(t *testing.T) {
			c := &stubClient{err: tc.err}
			if _, err := uploadWithRetry(t.Context(), c, nil, quick, &workerv0.UploadEvidenceRequest{}, nil); connect.CodeOf(err) != connect.CodeOf(tc.err) {
				t.Fatalf("err %v", err)
			}
			if (c.calls > 1) != tc.wantRetry {
				t.Fatalf("%d calls", c.calls)
			}
		})
	}
	t.Run("cancelled context stops the wait", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		slow := retryPolicy{giveUpAfter: time.Hour, first: time.Hour, growBelow: time.Hour}
		c := &stubClient{err: connect.NewError(connect.CodeUnavailable, "down")}
		if _, err := registerWithRetry(ctx, c, nil, slow, &workerv0.RegisterRequest{}); !errors.Is(err, context.Canceled) {
			t.Fatalf("register err %v", err)
		}
		if _, err := uploadWithRetry(ctx, c, nil, slow, &workerv0.UploadEvidenceRequest{}, nil); !errors.Is(err, context.Canceled) {
			t.Fatalf("upload err %v", err)
		}
	})
}

func digestOf(t *testing.T, plan *planv0.Plan) [32]byte {
	t.Helper()
	sum, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	return sum
}
