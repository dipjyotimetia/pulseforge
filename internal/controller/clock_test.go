package controller

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	workerv0 "github.com/dipjyotimetia/pulseforge/contracts/worker/v0"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
	"github.com/dipjyotimetia/pulseforge/internal/engine/run"
	"google.golang.org/grpc/test/bufconn"
)

func TestClockEstimator(t *testing.T) {
	var c clockEstimator
	if _, _, ok := c.best(); ok {
		t.Fatal("estimate before any sample")
	}
	if c.offset() != 0 {
		t.Fatal("offset before any sample")
	}
	// Controller runs 5ms ahead; a slow round trip skews the midpoint, a
	// fast one pins it down, and the fast one wins.
	const ms = int64(time.Millisecond)
	base := int64(1_800_000_000) * int64(time.Second)
	c.observe(base, base+5*ms+40*ms, base+50*ms) // rtt 50ms, queueing on the way back
	c.observe(base+100*ms, base+106*ms, base+102*ms)
	off, rtt, ok := c.best()
	if !ok || rtt != 2*time.Millisecond || off != 5*time.Millisecond {
		t.Fatalf("best offset %s rtt %s ok %v", off, rtt, ok)
	}
	// Junk acknowledgements from an old controller, or a clock that went
	// backwards mid round trip, are ignored.
	c.observe(base, 0, base+ms)
	c.observe(base+ms, base, base)
	if _, rtt, _ := c.best(); rtt != 2*time.Millisecond {
		t.Fatalf("junk sample changed the estimate: rtt %s", rtt)
	}
	// The window slides: once the good sample ages out, newer ones rule.
	for i := 0; i < clockWindow; i++ {
		at := base + int64(i+2)*int64(time.Second)
		c.observe(at, at+5*ms-3*ms, at+10*ms) // midpoint at+5ms, controller 3ms behind
	}
	off, rtt, _ = c.best()
	if rtt != 10*time.Millisecond || off != -3*time.Millisecond {
		t.Fatalf("after window slid: offset %s rtt %s", off, rtt)
	}
}

func TestSkewHelpers(t *testing.T) {
	for _, tc := range []struct {
		off, rtt, want time.Duration
	}{
		{0, 0, 0},
		{10 * time.Millisecond, 4 * time.Millisecond, 8 * time.Millisecond},
		{-10 * time.Millisecond, 4 * time.Millisecond, 8 * time.Millisecond},
		{time.Millisecond, 10 * time.Millisecond, 0},
	} {
		if got := skewBound(tc.off, tc.rtt); got != tc.want {
			t.Errorf("skewBound(%s,%s) = %s want %s", tc.off, tc.rtt, got, tc.want)
		}
	}
	if got := toLocalClock(1000, 300); got != 700 {
		t.Errorf("toLocalClock = %d", got)
	}
	if got := toLocalClock(0, 300); got != 0 {
		t.Errorf("toLocalClock kept zero as %d", got)
	}
	for in, want := range map[string]string{
		"127.0.0.1:9090":          "http://127.0.0.1:9090",
		"passthrough:///bufnet":   "http://bufnet",
		"dns:///ctl:9090":         "http://ctl:9090",
		"https://ctl.example/":    "https://ctl.example",
		"http://ctl.example:9090": "http://ctl.example:9090",
	} {
		if got := controllerURL(in, false); got != want {
			t.Errorf("controllerURL(%q) = %q want %q", in, got, want)
		}
	}
	if got := controllerURL("ctl:9090", true); got != "https://ctl:9090" {
		t.Errorf("TLS url %q", got)
	}
	for err, want := range map[error]bool{
		nil:                 false,
		io.EOF:              false,
		errors.New("reset"): false,
		connect.NewError(connect.CodeUnavailable, "down"):           false,
		connect.NewError(connect.CodeUnauthenticated, "bad token"):  true,
		connect.NewError(connect.CodeFailedPrecondition, "unknown"): true,
		connect.NewError(connect.CodeAborted, "lease rejected"):     true,
	} {
		if got := permanentSessionError(err); got != want {
			t.Errorf("permanentSessionError(%v) = %v", err, got)
		}
	}
}

// The fleet verdict records every worker's clock and, with MaxClockSkew,
// turns invalid when a worker's offset is too uncertain or unmeasured.
func TestFleetClockSkewGate(t *testing.T) {
	for _, tc := range []struct {
		name    string
		max     time.Duration
		rttB    time.Duration
		measure bool
		invalid bool
	}{
		{"recorded only", 0, time.Second, true, false},
		{"within bound", 20 * time.Millisecond, 10 * time.Millisecond, true, false},
		{"too uncertain", 20 * time.Millisecond, 100 * time.Millisecond, true, true},
		{"never measured", 20 * time.Millisecond, 0, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			m := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 2, MaxClockSkew: tc.max})
			op := operator()
			plan := testPlan("demo", int64(time.Minute), 1, 1)
			if err := m.Open(op, plan); err != nil {
				t.Fatal(err)
			}
			sum, _ := canonical.Digest(plan)
			if err := m.Start(op, "demo"); err != nil {
				t.Fatal(err)
			}
			for _, sub := range []string{"a", "b"} {
				tok := IssueToken(testSecret, RoleWorker, sub)
				resp, err := m.Register(incomingAuth(tok), &workerv0.RegisterRequest{RunId: "demo", WorkerInstanceId: sub, PlanContentDigest: sum[:]})
				if err != nil {
					t.Fatal(err)
				}
				m.mu.Lock()
				w := m.workers[sub]
				w.clockMeasured = sub == "a" || tc.measure
				w.clockOffset = 3 * time.Millisecond
				w.clockRTT = 2 * time.Millisecond
				if sub == "b" {
					w.clockRTT = tc.rttB
				}
				m.mu.Unlock()
				up, err := m.UploadEvidence(incomingAuth(tok), &workerv0.UploadEvidenceRequest{
					RunId: "demo", WorkerId: sub, FencingToken: resp.GetFencingToken(),
					Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: minimalBundle(t)},
				})
				if err != nil || !up.GetAccepted() {
					t.Fatalf("upload %s %+v %v", sub, up, err)
				}
			}
			if err := m.Finish(op, "demo"); err != nil {
				t.Fatal(err)
			}
			rep, _ := m.Report()
			gated := false
			for i := range rep.Validity {
				v := &rep.Validity[i]
				if v.Signal == "clock_skew_uncertainty_ms" {
					gated = true
					if v.Passed == tc.invalid {
						t.Fatalf("clock record observed %g limit %g passed %v", v.Observed, v.Limit, v.Passed)
					}
				}
			}
			if gated != (tc.max > 0) {
				t.Fatalf("clock gate present %v with max %s", gated, tc.max)
			}
			if rep.Invalid != tc.invalid || (tc.invalid && rep.ExitCode != 2) {
				t.Fatalf("invalid %v exit %d", rep.Invalid, rep.ExitCode)
			}
			raw, err := os.ReadFile(filepath.Join(dir, "demo", "merged", "fleet.json"))
			if err != nil {
				t.Fatal(err)
			}
			var fleet struct {
				Clock map[string]WorkerClock `json:"clock"`
			}
			if err := json.Unmarshal(raw, &fleet); err != nil {
				t.Fatal(err)
			}
			if a := fleet.Clock["a"]; !a.Measured || a.OffsetNano != int64(3*time.Millisecond) || a.RTTNano != int64(2*time.Millisecond) {
				t.Fatalf("fleet clock a %+v", a)
			}
			if fleet.Clock["b"].Measured != tc.measure {
				t.Fatalf("fleet clock b %+v", fleet.Clock["b"])
			}
		})
	}
}

// trackingDialer remembers every connection it opens so a test can cut one.
type trackingDialer struct {
	lis   *bufconn.Listener
	mu    sync.Mutex
	conns []net.Conn
}

func (d *trackingDialer) dial(ctx context.Context, _ string) (net.Conn, error) {
	c, err := d.lis.DialContext(ctx)
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	d.conns = append(d.conns, c)
	d.mu.Unlock()
	return c, nil
}

func (d *trackingDialer) cutAll() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, c := range d.conns {
		_ = c.Close()
	}
	n := len(d.conns)
	d.conns = nil
	return n
}

func (d *trackingDialer) count() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.conns)
}

// A worker whose connection drops mid-run reopens its Session and still
// gets the Pause and Resume sent after the drop; it also reports a clock
// measurement the controller shows in its status.
func TestWorkerReconnectsSession(t *testing.T) {
	op := operator()
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), LeaseTTL: 10 * time.Second})
	plan := testPlan("demo", int64(time.Hour), 1)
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
		for i := 0; i < 1000; i++ {
			if _, _, _, ok := m.WorkerAssignment("w"); ok {
				_ = m.Start(op, "demo")
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	waitFor := func(cond func() bool) bool {
		for i := 0; i < 1000; i++ {
			if cond() {
				return true
			}
			time.Sleep(5 * time.Millisecond)
		}
		return false
	}
	measured := func() bool {
		for _, ws := range m.Status(time.Now()).GetWorkers() {
			if ws.GetWorkerId() == "w" && ws.GetClockMeasured() {
				return true
			}
		}
		return false
	}
	d := &trackingDialer{lis: lis}
	exec := func(ctx context.Context, cfg run.Config) (run.Summary, error) {
		if !waitFor(measured) {
			t.Error("controller never saw a clock measurement")
		}
		if n := d.cutAll(); n == 0 {
			t.Error("no connection to cut")
		}
		if err := m.Pause(op, "demo"); err != nil {
			t.Error(err)
		}
		if !waitFor(cfg.Pause) {
			t.Error("pause sent after the drop never reached the engine")

		}
		if err := m.Resume(op, "demo"); err != nil {
			t.Error(err)
		}
		if !waitFor(func() bool { return !cfg.Pause() }) {
			t.Error("resume never reached the engine")
		}
		if d.count() == 0 {
			t.Error("worker did not redial")
		}
		return run.Summary{BundleDir: bundleDir(t)}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := RunWorker(ctx, WorkerConfig{Addr: "bufnet", Plan: plan, Token: IssueToken(testSecret, RoleWorker, "w"), Dial: d.dial, Exec: exec}); err != nil {
		t.Fatal(err)
	}
}

func TestRunControlOrdersFramesAndAcks(t *testing.T) {
	c := newRunControl()
	start := &workerv0.StartScenario{ScenarioIndex: 1}
	cmd := func(v uint64, sc *workerv0.ScenarioCommand) *workerv0.SessionFrame {
		sc.StateVersion = v
		return scenarioFrame(sc)
	}
	// An ack from before the run started carries no start and changes nothing.
	c.applyAck(&workerv0.HeartbeatAck{StateVersion: 1})
	select {
	case <-c.started:
		t.Fatal("started without a start")
	default:
	}
	// A lost Start frame is made up for by the next ack.
	c.applyAck(&workerv0.HeartbeatAck{StateVersion: 2, Start: start})
	select {
	case <-c.started:
	default:
		t.Fatal("ack did not start the worker")
	}
	if c.startCommand() != start {
		t.Fatal("wrong start command")
	}
	// Pause at v3, then an ack still at v2 (sent before the pause) arrives:
	// it must not resume the worker.
	c.applyFrame(cmd(3, &workerv0.ScenarioCommand{Command: &workerv0.ScenarioCommand_Pause{Pause: &workerv0.PauseScenario{}}}))
	c.applyAck(&workerv0.HeartbeatAck{StateVersion: 2, Start: start, Paused: false})
	if !c.paused.Load() {
		t.Fatal("stale ack undid a pause")
	}
	// A lost Resume (v4) is carried out by the v4 ack.
	c.applyAck(&workerv0.HeartbeatAck{StateVersion: 4, Start: start, Paused: false})
	if c.paused.Load() {
		t.Fatal("ack did not resume")
	}
	// A late Pause frame at v3 is older than the applied v4.
	c.applyFrame(cmd(3, &workerv0.ScenarioCommand{Command: &workerv0.ScenarioCommand_Pause{Pause: &workerv0.PauseScenario{}}}))
	if c.paused.Load() {
		t.Fatal("stale pause frame applied")
	}
	// Frames from controllers without versions always apply.
	c.applyFrame(cmd(0, &workerv0.ScenarioCommand{Command: &workerv0.ScenarioCommand_Pause{Pause: &workerv0.PauseScenario{}}}))
	if !c.paused.Load() {
		t.Fatal("unversioned pause ignored")
	}
	c.applyAck(&workerv0.HeartbeatAck{StateVersion: 5, Stop: true})
	c.applyFrame(stopFrame("again")) // closing twice must not panic
	select {
	case <-c.stopped:
	default:
		t.Fatal("stop not applied")
	}
}

// Workers that register while Start runs each get exactly one StartScenario.
func TestStartRacesRegister(t *testing.T) {
	for round := 0; round < 20; round++ {
		m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 6, StartLead: -1})
		op := operator()
		plan := testPlan("demo", int64(time.Minute), 1)
		if err := m.Open(op, plan); err != nil {
			t.Fatal(err)
		}
		sum, _ := canonical.Digest(plan)
		var wg sync.WaitGroup
		subs := []string{"a", "b", "c", "d", "e", "f"}
		for _, sub := range subs {
			wg.Add(1)
			go func() {
				defer wg.Done()
				tok := IssueToken(testSecret, RoleWorker, sub)
				if _, err := m.Register(incomingAuth(tok), &workerv0.RegisterRequest{RunId: "demo", WorkerInstanceId: sub, PlanContentDigest: sum[:]}); err != nil {
					t.Error(err)
				}
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := m.Start(op, "demo"); err != nil {
				t.Error(err)
			}
		}()
		wg.Wait()
		for _, sub := range subs {
			starts := 0
			q := m.workers[sub].inbox
			for {
				f, ok := q.pop()
				if !ok {
					break
				}
				if f.GetScenarioCommand().GetStart() != nil {
					starts++
				}
			}
			if starts != 1 {
				t.Fatalf("round %d: worker %s got %d starts", round, sub, starts)
			}
		}
	}
}

func TestFrameQueue(t *testing.T) {
	q := newFrameQueue(2)
	a, b, c := stopFrame("a"), stopFrame("b"), stopFrame("c")
	if !q.push(a) || !q.push(b) || q.push(c) {
		t.Fatal("depth bound not enforced")
	}
	if q.room(1) {
		t.Fatal("room on a full queue")
	}
	f, _ := q.pop()
	if f != a {
		t.Fatal("not FIFO")
	}
	q.pushFront(a, c) // put back past the bound, in order, ahead of b
	for _, want := range []*workerv0.SessionFrame{a, c, b} {
		if got, ok := q.pop(); !ok || got != want {
			t.Fatalf("got %v want %v", got.GetStop().GetReason(), want.GetStop().GetReason())
		}
	}
	if _, ok := q.pop(); ok || q.len() != 0 {
		t.Fatal("queue not empty")
	}
	select {
	case <-q.ready:
	default:
		t.Fatal("push did not signal")
	}
}
