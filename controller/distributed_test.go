package controller

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	workerv0 "github.com/dipjyotimetia/pulseforge/contracts/worker/v0"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
	iev "github.com/dipjyotimetia/pulseforge/internal/evidence"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// A run that Tick moved to finalizing at its hard end must still finish.
func TestFinishAfterHardEnd(t *testing.T) {
	op := operator()
	m := New(Options{Secret: testSecret, Dir: t.TempDir()})
	if err := m.Open(op, testPlan("demo", int64(time.Second), 1)); err != nil {
		t.Fatal(err)
	}
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	if err := m.Tick(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if got := phaseOf(t, m, "demo"); got != PhaseFinalizing {
		t.Fatalf("phase %s", got)
	}
	if err := m.Finish(op, "demo"); err != nil {
		t.Fatalf("finish after hard end: %v", err)
	}
	if got := phaseOf(t, m, "demo"); got != PhaseCompleted {
		t.Fatalf("phase %s", got)
	}
}

// The hard end counts from Start, so time spent between Open and Start
// does not eat into the run.
func TestHardEndCountsFromStart(t *testing.T) {
	op := operator()
	m := New(Options{Secret: testSecret, Dir: t.TempDir()})
	if err := m.Open(op, testPlan("demo", int64(time.Minute), 1)); err != nil {
		t.Fatal(err)
	}
	m.mu.Lock()
	m.openedAt = time.Now().Add(-time.Hour)
	m.mu.Unlock()
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	if err := m.Tick(time.Now().Add(30 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if got := phaseOf(t, m, "demo"); got != PhaseRunning {
		t.Fatalf("phase %s, want running until a minute after start", got)
	}
	if err := m.Tick(time.Now().Add(2 * time.Minute)); err != nil {
		t.Fatal(err)
	}
	if got := phaseOf(t, m, "demo"); got != PhaseFinalizing {
		t.Fatalf("phase %s", got)
	}
}

func TestWorkerCannotActAsAnotherWorker(t *testing.T) {
	op := operator()
	m := New(Options{Secret: testSecret, Dir: t.TempDir()})
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	sum, _ := canonical.Digest(plan)
	victim := IssueToken(testSecret, RoleWorker, "b")
	reg, err := m.Register(incomingAuth(victim), &workerv0.RegisterRequest{
		RunId: "demo", WorkerInstanceId: "b", PlanContentDigest: sum[:],
	})
	if err != nil {
		t.Fatal(err)
	}
	attacker := incomingAuth(IssueToken(testSecret, RoleWorker, "a"))
	_, err = m.Register(attacker, &workerv0.RegisterRequest{
		RunId: "demo", WorkerInstanceId: "b", PlanContentDigest: sum[:],
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("hijack register: %v", err)
	}
	_, err = m.UploadEvidence(attacker, &workerv0.UploadEvidenceRequest{
		RunId: "demo", WorkerId: "b", FencingToken: reg.GetFencingToken(),
		Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: []byte("x")},
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("hijack upload: %v", err)
	}
	// The victim's lease survived the attempts.
	up, err := m.UploadEvidence(incomingAuth(victim), &workerv0.UploadEvidenceRequest{
		RunId: "demo", WorkerId: "b", FencingToken: reg.GetFencingToken(),
		Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: minimalBundle(t)},
	})
	if err != nil || !up.GetAccepted() {
		t.Fatalf("victim upload %+v %v", up, err)
	}

	client := bufClient(t, m)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sess := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+IssueToken(testSecret, RoleWorker, "a"), "worker-id", "b")
	stream, err := client.Session(sess)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); status.Code(err) != codes.FailedPrecondition && status.Code(err) != codes.PermissionDenied {
		t.Fatalf("hijack session: %v", err)
	}
}

func TestWorkerIDMustBeSafePathElement(t *testing.T) {
	op := operator()
	dir := t.TempDir()
	m := New(Options{Secret: testSecret, Dir: dir})
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	sum, _ := canonical.Digest(plan)
	for _, id := range []string{"../../escape", "a/b", "..", "a b"} {
		tok := IssueToken(testSecret, RoleWorker, id)
		_, err := m.Register(incomingAuth(tok), &workerv0.RegisterRequest{
			RunId: "demo", WorkerInstanceId: id, PlanContentDigest: sum[:],
		})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("id %q: %v", id, err)
		}
	}
}

// A worker that registers after Start still receives StartScenario, with the
// same scheduled start as the rest of the run.
func TestLateWorkerGetsStart(t *testing.T) {
	op := operator()
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), StartLead: 3 * time.Second})
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	before := time.Now()
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	sum, _ := canonical.Digest(plan)
	client := bufClient(t, m)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	auth := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+IssueToken(testSecret, RoleWorker, "late"), "worker-id", "late")
	if _, err := client.Register(auth, &workerv0.RegisterRequest{
		RunId: "demo", WorkerInstanceId: "late", PlanContentDigest: sum[:],
	}); err != nil {
		t.Fatal(err)
	}
	stream, err := client.Session(auth)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	start := frame.GetScenarioCommand().GetStart()
	if start == nil {
		t.Fatalf("frame %+v", frame)
	}
	at := time.Unix(0, start.GetScheduledStartUnixNano())
	if at.Before(before.Add(3 * time.Second)) {
		t.Fatalf("scheduled start %s is not after the lead", at)
	}
}

func TestStartDelay(t *testing.T) {
	now := time.Unix(100, 0)
	cases := []struct {
		at   int64
		want time.Duration
	}{
		{0, 0},
		{now.Add(-time.Second).UnixNano(), 0},
		{now.Add(1500 * time.Millisecond).UnixNano(), 1500 * time.Millisecond},
		{now.Add(time.Hour).UnixNano(), maxStartWait},
	}
	for _, c := range cases {
		if got := startDelay(c.at, now); got != c.want {
			t.Fatalf("startDelay(%d) = %s want %s", c.at, got, c.want)
		}
	}
}

func TestDefaultStartLead(t *testing.T) {
	if New(Options{ExpectedWorkers: 1}).lead != 0 {
		t.Fatal("single worker should start at once")
	}
	if New(Options{ExpectedWorkers: 3}).lead != defaultStartLead {
		t.Fatal("multi worker lead")
	}
	if New(Options{ExpectedWorkers: 3, StartLead: -1}).lead != 0 {
		t.Fatal("negative lead disables")
	}
}

// Fleet-wide percentiles come from merging the HDR histograms, not from the
// per-worker percentiles. A fast worker and a slow worker each with half the
// traffic must give a p50 near the fast value and a p99 near the slow one.
func TestFinishMergesHistograms(t *testing.T) {
	dir := t.TempDir()
	m := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 2})
	op := operator()
	plan := testPlan("demo", int64(time.Minute), 1, 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	sum, _ := canonical.Digest(plan)
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	lat := map[string]int64{"a": int64(time.Millisecond), "b": int64(100 * time.Millisecond)}
	for _, sub := range []string{"a", "b"} {
		tok := IssueToken(testSecret, RoleWorker, sub)
		resp, err := m.Register(incomingAuth(tok), &workerv0.RegisterRequest{
			RunId: "demo", WorkerInstanceId: sub, PlanContentDigest: sum[:],
		})
		if err != nil {
			t.Fatal(err)
		}
		h := iev.NewLatencyHistogram()
		for i := 0; i < 100; i++ {
			if err := h.RecordValue(lat[sub]); err != nil {
				t.Fatal(err)
			}
		}
		body := zipWithHistogram(t, "op.latency", h)
		up, err := m.UploadEvidence(incomingAuth(tok), &workerv0.UploadEvidenceRequest{
			RunId: "demo", WorkerId: sub, FencingToken: resp.GetFencingToken(),
			Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: body},
		})
		if err != nil || !up.GetAccepted() {
			t.Fatalf("upload %s %+v %v", sub, up, err)
		}
	}
	if err := m.Finish(op, "demo"); err != nil {
		t.Fatal(err)
	}
	got := m.MergedLatency()["op.latency"]
	if got.Count != 200 {
		t.Fatalf("count %d", got.Count)
	}
	near := func(v, want int64) bool { return v >= want*99/100 && v <= want*101/100 }
	if !near(got.P50, int64(time.Millisecond)) || !near(got.P99, int64(100*time.Millisecond)) {
		t.Fatalf("merged %+v", got)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "demo", "merged", "latency.json"))
	if err != nil {
		t.Fatal(err)
	}
	var disk map[string]SeriesSummary
	if err := json.Unmarshal(raw, &disk); err != nil || disk["op.latency"].Count != 200 {
		t.Fatalf("disk %s %v", raw, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "demo", "merged", "histograms", "op.latency.pb")); err != nil {
		t.Fatal(err)
	}
}

func TestUploadRejectsPathSeries(t *testing.T) {
	h := iev.NewLatencyHistogram()
	_ = h.RecordValue(int64(time.Millisecond))
	if _, err := inspectBundle(zipWithHistogram(t, "../evil", h)); err == nil {
		t.Fatal("expected invalid series error")
	}
}

// The token MAC is an HMAC, not a bare hash of secret|role|subject.
func TestTokenIsHMAC(t *testing.T) {
	legacy := sha256.Sum256([]byte(testSecret + "|" + RoleWorker + "|w"))
	if _, err := ParseToken(testSecret, RoleWorker+":w:"+hex.EncodeToString(legacy[:])); err == nil {
		t.Fatal("bare-hash token accepted")
	}
	if _, err := ParseToken(testSecret, IssueToken(testSecret, RoleWorker, "w")); err != nil {
		t.Fatal(err)
	}
}

func zipWithHistogram(t *testing.T, series string, h *hdr.Histogram) []byte {
	t.Helper()
	msg, err := iev.ToProto(series, h)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := proto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	counters, err := proto.Marshal(&evidencev0.Counters{Values: map[string]uint64{"ops": 1}})
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for _, f := range []struct {
		name string
		body []byte
	}{
		{"counters.pb", counters},
		{"plan.pb", []byte("same-plan")},
		{"histograms/series.pb", raw},
	} {
		w, err := zw.Create(f.name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(f.body); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestStartFrameCarriesArrivalBudget(t *testing.T) {
	m := New(Options{MaxArrivals: 50_000})
	f := startFrame(0, time.Unix(100, 0), time.Minute, m.budget)
	if got := f.GetScenarioCommand().GetStart().GetMaxArrivals(); got != 50_000 {
		t.Fatalf("max arrivals %d", got)
	}
}

func TestUploadRequiresZipWithCounters(t *testing.T) {
	for name, body := range map[string][]byte{
		"raw bytes":   []byte("not a zip"),
		"no counters": zipFiles(t, map[string][]byte{"plan.pb": []byte("p")}),
		"nested only": zipFiles(t, map[string][]byte{"x/counters.pb": nil}),
	} {
		if _, err := inspectBundle(body); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := inspectBundle(minimalBundle(t)); err != nil {
		t.Fatalf("minimal bundle: %v", err)
	}
}

func zipFiles(t *testing.T, files map[string][]byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for name, body := range files {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(body); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// A reconnecting worker's newer Session stream replaces the older one, so
// commands are never split between two streams.
func TestNewSessionSupersedesOld(t *testing.T) {
	op := operator()
	m := New(Options{Secret: testSecret, Dir: t.TempDir()})
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	sum, _ := canonical.Digest(plan)
	client := bufClient(t, m)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	auth := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+IssueToken(testSecret, RoleWorker, "w"), "worker-id", "w")
	if _, err := client.Register(auth, &workerv0.RegisterRequest{
		RunId: "demo", WorkerInstanceId: "w", PlanContentDigest: sum[:],
	}); err != nil {
		t.Fatal(err)
	}
	waitGen := func(want uint64) {
		t.Helper()
		for i := 0; i < 500; i++ {
			m.mu.Lock()
			got := m.workers["w"].sessGen
			m.mu.Unlock()
			if got >= want {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("session %d never attached", want)
	}
	old, err := client.Session(auth)
	if err != nil {
		t.Fatal(err)
	}
	waitGen(1)
	fresh, err := client.Session(auth)
	if err != nil {
		t.Fatal(err)
	}
	waitGen(2)
	if _, err := old.Recv(); status.Code(err) != codes.Aborted {
		t.Fatalf("old session: %v", err)
	}
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	frame, err := fresh.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if frame.GetScenarioCommand().GetStart() == nil {
		t.Fatalf("new session frame %+v", frame)
	}
}
