package controller

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"github.com/dipjyotimetia/typhon/internal/engine/run"
	"google.golang.org/protobuf/proto"
)

const hostAdminSecret = "typhon-host-admin-secret-0123456789abcdef"

// hostPlan is the plan a hosted test run of the given name compiles to.
func hostPlan(name string) *planv0.Plan {
	return &planv0.Plan{
		Header:    &planv0.Header{Name: name, HardEndUnixNano: int64(2 * time.Second)},
		Scenarios: []*planv0.Scenario{{WorkloadModel: "constant:10/s", InFlightCeiling: 4}},
	}
}

// hostCompile reads the first scenario file's content as the plan name.
func hostCompile(_ string, scenarios []string, _ bool) (*planv0.Plan, []byte, error) {
	raw, err := os.ReadFile(scenarios[0])
	if err != nil {
		return nil, nil, err
	}
	return hostPlan(strings.TrimSpace(string(raw))), nil, nil
}

type testHost struct {
	h    *Host
	addr string
	dir  string
}

func newTestHost(t *testing.T, mod func(*HostOptions)) *testHost {
	t.Helper()
	dir := t.TempDir()
	opts := HostOptions{Secret: hostAdminSecret, Dir: dir, Compile: hostCompile, Poll: 20 * time.Millisecond}
	if mod != nil {
		mod(&opts)
	}
	h, err := NewHost(opts)
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = h.Serve(lis) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
		defer cancel()
		_ = h.Shutdown(ctx)
		_ = lis.Close()
	})
	return &testHost{h: h, addr: lis.Addr().String(), dir: dir}
}

func (th *testHost) admin(t *testing.T) (context.Context, interface {
	CreateRun(context.Context, *workerv0.CreateRunRequest) (*workerv0.CreateRunResponse, error)
	ListRuns(context.Context, *workerv0.ListRunsRequest) (*workerv0.ListRunsResponse, error)
	GetRun(context.Context, *workerv0.GetRunRequest) (*workerv0.RunSummary, error)
	CancelRun(context.Context, *workerv0.CancelRunRequest) (*workerv0.RunSummary, error)
}) {
	t.Helper()
	c, closeIdle, err := NewRunAdminClient(th.addr, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeIdle)
	return WithBearer(t.Context(), IssueToken(hostAdminSecret, RoleOperator, "admin")), c
}

func submit(t *testing.T, th *testHost, name string, workers uint32) *workerv0.CreateRunResponse {
	t.Helper()
	ctx, c := th.admin(t)
	res, err := c.CreateRun(ctx, &workerv0.CreateRunRequest{
		Files:               []*workerv0.PlanFile{{Path: "plans/" + name + ".yaml", Content: []byte(name)}, {Path: "plans/data/rows.csv", Content: []byte("id\n1\n")}},
		Workers:             workers,
		Team:                "team-" + name,
		RegisterTimeoutNano: int64(20 * time.Second),
		FinishGraceNano:     int64(20 * time.Second),
	})
	if err != nil {
		t.Fatalf("create %s: %v", name, err)
	}
	return res
}

// countingExec uploads a bundle whose completed counter is n.
func countingExec(t *testing.T, n uint64) ExecFunc {
	return func(context.Context, run.Config) (run.Summary, error) {
		dir := t.TempDir()
		raw, err := proto.Marshal(&evidencev0.Counters{Values: map[string]uint64{"completed": n}})
		if err != nil {
			return run.Summary{}, err
		}
		if err := os.WriteFile(filepath.Join(dir, "counters.pb"), raw, 0o644); err != nil {
			return run.Summary{}, err
		}
		return run.Summary{BundleDir: dir, Histograms: map[string]*hdr.Histogram{}}, nil
	}
}

func startWorkers(t *testing.T, ctx context.Context, addr, name, token string, n int, exec ExecFunc) <-chan error {
	errs := make(chan error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			errs <- RunWorker(ctx, WorkerConfig{
				Addr: addr, Plan: hostPlan(name), Token: token,
				InstanceID: name + "-w" + string(rune('0'+i)), Exec: exec,
			})
		})
	}
	go func() {
		wg.Wait()
		close(errs)
	}()
	return errs
}

// Two runs of different plans, admitted with different credentials, run
// at once on one Host; every cross-run use of a credential is refused; each
// finishes with its own evidence, merged from its own workers only.
func TestHostTwoConcurrentRunsAreIsolated(t *testing.T) {
	th := newTestHost(t, func(o *HostOptions) { o.MaxRuns = 2 })
	a := submit(t, th, "alpha", 2)
	b := submit(t, th, "beta", 1)
	if a.GetRunId() != "alpha" || b.GetRunId() != "beta" {
		t.Fatalf("run ids %q %q", a.GetRunId(), b.GetRunId())
	}
	if a.GetJoinToken() == b.GetJoinToken() || a.GetViewerToken() == b.GetViewerToken() {
		t.Fatal("runs share tokens")
	}
	ctx, admin := th.admin(t)

	// --max-runs 2: a third run is refused while both are in progress.
	_, err := admin.CreateRun(ctx, &workerv0.CreateRunRequest{Files: []*workerv0.PlanFile{{Path: "g.yaml", Content: []byte("gamma")}}, Workers: 1})
	if connect.CodeOf(err) != connect.CodeResourceExhausted {
		t.Fatalf("third run: %v, want ResourceExhausted", err)
	}

	// A worker token of run A cannot act on run B: alpha's join token
	// naming beta in the request reaches alpha, which does not know beta.
	sumB, _ := canonical.Digest(hostPlan("beta"))
	wc, closeIdle := newWorkerClient(th.addr, nil, nil)
	defer closeIdle()
	_, err = wc.Register(withHeader(t.Context(), http.Header{"Authorization": {"Bearer " + a.GetJoinToken()}}), &workerv0.RegisterRequest{
		RunId: "beta", WorkerInstanceId: "intruder", PlanContentDigest: sumB[:], AcceptsStartBinding: true,
	})
	if err == nil || connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("alpha's join token registered on beta: %v", err)
	}
	// A token that names beta but is signed with alpha's secret reaches
	// beta and fails its MAC check.
	alphaMgr := th.h.Manager("alpha")
	forged := IssueJoinToken(alphaMgr.secret, "beta", alphaMgr.joinNonce, time.Now().Add(time.Hour))
	_, err = wc.Register(withHeader(t.Context(), http.Header{"Authorization": {"Bearer " + forged}}), &workerv0.RegisterRequest{
		RunId: "beta", WorkerInstanceId: "intruder", PlanContentDigest: sumB[:], AcceptsStartBinding: true,
	})
	if connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("forged token on beta: %v, want Unauthenticated", err)
	}
	// The admin token is good on no run's worker API.
	_, err = wc.Register(withHeader(t.Context(), http.Header{"Authorization": {"Bearer " + IssueToken(hostAdminSecret, RoleOperator, "admin")}}), &workerv0.RegisterRequest{RunId: "beta"})
	if connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("admin token on the worker API: %v", err)
	}
	// alpha's viewer cannot read beta, by summary, status, Watch or cancel.
	if code := getStatus(t, th.addr+"/api/runs/beta", a.GetViewerToken()); code != http.StatusUnauthorized {
		t.Fatalf("alpha viewer read beta: %d", code)
	}
	if code := getStatus(t, th.addr+"/runs/beta/api/status", a.GetViewerToken()); code != http.StatusUnauthorized {
		t.Fatalf("alpha viewer read beta's status: %d", code)
	}
	if code := getStatus(t, th.addr+"/api/status", a.GetViewerToken()); code != http.StatusOK {
		t.Fatalf("alpha viewer read alpha's status: %d", code)
	}
	if code := getStatus(t, th.addr+"/api/runs", a.GetOperatorToken()); code != http.StatusUnauthorized {
		t.Fatalf("a run token listed every run: %d", code)
	}
	if _, err := admin.CancelRun(WithBearer(t.Context(), a.GetOperatorToken()), &workerv0.CancelRunRequest{RunId: "beta"}); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("alpha operator cancelled beta: %v", err)
	}
	if _, err := admin.GetRun(WithBearer(t.Context(), a.GetViewerToken()), &workerv0.GetRunRequest{RunId: "alpha"}); err != nil {
		t.Fatalf("alpha viewer GetRun alpha: %v", err)
	}
	watch := workerv0.WatchRequest{RunId: "beta"}
	ws, err := wc.Watch(withHeader(t.Context(), http.Header{"Authorization": {"Bearer " + a.GetViewerToken()}}), &watch)
	if err == nil {
		_, err = ws.Receive()
	}
	if connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("alpha viewer watched beta: %v", err)
	}

	wctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	errsA := startWorkers(t, wctx, th.addr, "alpha", a.GetJoinToken(), 2, countingExec(t, 7))
	errsB := startWorkers(t, wctx, th.addr, "beta", b.GetJoinToken(), 1, countingExec(t, 11))
	for _, errs := range []<-chan error{errsA, errsB} {
		for err := range errs {
			if err != nil {
				t.Fatalf("worker: %v", err)
			}
		}
	}
	for _, id := range []string{"alpha", "beta"} {
		if err := th.h.Wait(wctx, id); err != nil {
			t.Fatal(err)
		}
	}
	res, err := admin.ListRuns(ctx, &workerv0.ListRunsRequest{})
	if err != nil || len(res.GetRuns()) != 2 {
		t.Fatalf("list %v %v", res, err)
	}
	want := map[string]uint64{"alpha": 14, "beta": 11}
	dirs := map[string]bool{}
	for _, s := range res.GetRuns() {
		if !s.GetVerdictReady() || s.GetPhase() != string(PhaseCompleted) || s.GetFinishedUnixNano() == 0 || s.GetMemoryReservedBytes() != 0 {
			t.Fatalf("run %+v", s)
		}
		if s.GetTeam() != "team-"+s.GetRunId() {
			t.Fatalf("team %q", s.GetTeam())
		}
		m := th.h.Manager(s.GetRunId())
		if got := m.MergedCounters()["completed"]; got != want[s.GetRunId()] {
			t.Fatalf("%s merged completed=%d, want %d (its own workers only)", s.GetRunId(), got, want[s.GetRunId()])
		}
		md := m.MergedDir()
		if !strings.HasPrefix(md, filepath.Join(th.dir, s.GetEvidenceId())) {
			t.Fatalf("%s merged dir %s not under its evidence id %s", s.GetRunId(), md, s.GetEvidenceId())
		}
		if _, err := os.Stat(filepath.Join(md, "fleet.json")); err != nil {
			t.Fatalf("%s: %v", s.GetRunId(), err)
		}
		dirs[md] = true
	}
	if len(dirs) != 2 {
		t.Fatalf("runs share an evidence dir: %v", dirs)
	}
	body := getBody(t, th.addr+"/metrics", IssueToken(hostAdminSecret, RoleOperator, "admin"))
	for _, want := range []string{`typhon_controller_slots{run="alpha"} 2`, `typhon_controller_slots{run="beta"} 1`, `typhon_serve_runs{phase="completed"} 2`, `typhon_serve_runs_refused_total{reason="runs"} 1`} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics lack %q:\n%s", want, body)
		}
	}
	if strings.Count(body, "# TYPE typhon_controller_slots gauge") != 1 {
		t.Fatalf("metric family split:\n%s", body)
	}
}

// Two runs of one plan at once get distinct run ids; each worker follows
// the run its join token names.
func TestHostSamePlanTwiceAtOnce(t *testing.T) {
	th := newTestHost(t, nil)
	a := submit(t, th, "alpha", 1)
	b := submit(t, th, "alpha", 1)
	if a.GetRunId() != "alpha" || b.GetRunId() == "alpha" || !strings.HasPrefix(b.GetRunId(), "alpha-") {
		t.Fatalf("run ids %q %q", a.GetRunId(), b.GetRunId())
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for _, r := range []struct {
		res *workerv0.CreateRunResponse
		n   uint64
	}{{a, 3}, {b, 5}} {
		for err := range startWorkers(t, ctx, th.addr, "alpha", r.res.GetJoinToken(), 1, countingExec(t, r.n)) {
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, r := range []struct {
		id string
		n  uint64
	}{{a.GetRunId(), 3}, {b.GetRunId(), 5}} {
		if err := th.h.Wait(ctx, r.id); err != nil {
			t.Fatal(err)
		}
		if got := th.h.Manager(r.id).MergedCounters()["completed"]; got != r.n {
			t.Fatalf("%s completed %d, want %d", r.id, got, r.n)
		}
	}
}

// A run whose reservation does not fit the memory budget, or the evidence
// budget, is refused; a finished run gives its reservation back.
func TestHostBudgetsRefuseAdmission(t *testing.T) {
	one := RunMemoryReservation(1, DefaultHostUploadsPerRun, DefaultMaxUploadBytes)
	th := newTestHost(t, func(o *HostOptions) {
		o.MemoryBudgetBytes = one + one/2
		o.EvidenceBudgetBytes = 3 * DefaultMaxUploadBytes
	})
	ctx, admin := th.admin(t)
	a := submit(t, th, "alpha", 1)
	_, err := admin.CreateRun(ctx, &workerv0.CreateRunRequest{Files: []*workerv0.PlanFile{{Path: "b.yaml", Content: []byte("beta")}}, Workers: 1})
	if connect.CodeOf(err) != connect.CodeResourceExhausted || !strings.Contains(err.Error(), "memory budget") {
		t.Fatalf("over the memory budget: %v", err)
	}
	if _, err := admin.CancelRun(WithBearer(t.Context(), a.GetOperatorToken()), &workerv0.CancelRunRequest{RunId: "alpha"}); err != nil {
		t.Fatal(err)
	}
	wctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := th.h.Wait(wctx, "alpha"); err != nil {
		t.Fatal(err)
	}
	s, err := admin.GetRun(ctx, &workerv0.GetRunRequest{RunId: "alpha"})
	if err != nil || s.GetPhase() != string(PhaseAborted) || s.GetError() != "cancelled before the start" {
		t.Fatalf("cancelled run %+v %v", s, err)
	}
	// Four workers' worth of evidence does not fit three.
	th2 := newTestHost(t, func(o *HostOptions) { o.EvidenceBudgetBytes = 3 * DefaultMaxUploadBytes })
	ctx2, admin2 := th2.admin(t)
	_, err = admin2.CreateRun(ctx2, &workerv0.CreateRunRequest{Files: []*workerv0.PlanFile{{Path: "b.yaml", Content: []byte("beta")}}, Workers: 4})
	if connect.CodeOf(err) != connect.CodeResourceExhausted || !strings.Contains(err.Error(), "evidence") {
		t.Fatalf("over the evidence budget: %v", err)
	}
	// A run over the per-run worker cap is refused too.
	th3 := newTestHost(t, func(o *HostOptions) { o.MaxWorkersPerRun = 2 })
	ctx3, admin3 := th3.admin(t)
	_, err = admin3.CreateRun(ctx3, &workerv0.CreateRunRequest{Files: []*workerv0.PlanFile{{Path: "b.yaml", Content: []byte("beta")}}, Workers: 3})
	if connect.CodeOf(err) != connect.CodeResourceExhausted {
		t.Fatalf("over the per-run worker cap: %v", err)
	}
}

// Only the admin token admits, and a submitted path cannot leave the plan.
func TestHostAdmissionChecks(t *testing.T) {
	th := newTestHost(t, nil)
	c, closeIdle, err := NewRunAdminClient(th.addr, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer closeIdle()
	req := &workerv0.CreateRunRequest{Files: []*workerv0.PlanFile{{Path: "a.yaml", Content: []byte("alpha")}}, Workers: 1}
	for _, tok := range []string{"", IssueToken("another-secret-that-is-long-enough-000", RoleOperator, "admin"), IssueToken(hostAdminSecret, RoleViewer, "admin")} {
		if _, err := c.CreateRun(WithBearer(t.Context(), tok), req); connect.CodeOf(err) != connect.CodeUnauthenticated {
			t.Fatalf("token %q admitted: %v", tok, err)
		}
	}
	ctx := WithBearer(t.Context(), IssueToken(hostAdminSecret, RoleOperator, "admin"))
	for _, p := range []string{"../x.yaml", "/etc/x.yaml", "a/../../x.yaml", `a\b.yaml`} {
		bad := &workerv0.CreateRunRequest{Files: []*workerv0.PlanFile{{Path: p, Content: []byte("alpha")}}, Workers: 1}
		if _, err := c.CreateRun(ctx, bad); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("path %q: %v", p, err)
		}
	}
	if _, err := c.GetRun(ctx, &workerv0.GetRunRequest{RunId: "nope"}); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("unknown run: %v", err)
	}
}

// Finished runs past --retain-finished are dropped from memory; their
// evidence stays on disk.
func TestHostRetention(t *testing.T) {
	th := newTestHost(t, func(o *HostOptions) { o.RetainFinished = 1 })
	ctx, admin := th.admin(t)
	var evidence []string
	for _, name := range []string{"alpha", "beta"} {
		res := submit(t, th, name, 1)
		wctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		for err := range startWorkers(t, wctx, th.addr, name, res.GetJoinToken(), 1, countingExec(t, 1)) {
			if err != nil {
				t.Fatal(err)
			}
		}
		if err := th.h.Wait(wctx, name); err != nil {
			t.Fatal(err)
		}
		cancel()
		evidence = append(evidence, res.GetEvidenceId())
		time.Sleep(10 * time.Millisecond)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		res, err := admin.ListRuns(ctx, &workerv0.ListRunsRequest{})
		if err != nil {
			t.Fatal(err)
		}
		if len(res.GetRuns()) == 1 && res.GetRuns()[0].GetRunId() == "beta" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("retained %v", res.GetRuns())
		}
		time.Sleep(50 * time.Millisecond)
	}
	for _, id := range evidence {
		if _, err := os.Stat(filepath.Join(th.dir, id, "merged")); err != nil {
			t.Fatalf("evidence of %s gone: %v", id, err)
		}
	}
}

func getStatus(t *testing.T, url, token string) int {
	t.Helper()
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+url, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, res.Body)
	_ = res.Body.Close()
	return res.StatusCode
}

func getBody(t *testing.T, url, token string) string {
	t.Helper()
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+url, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil && !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	return string(b)
}
