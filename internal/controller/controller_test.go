package controller

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	workerv0 "github.com/dipjyotimetia/pulseforge/contracts/worker/v0"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
	"github.com/dipjyotimetia/pulseforge/internal/engine/run"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

const testSecret = "pulseforge-test-secret-0123456789abcdef"

func testPlan(name string, hard int64, ceilings ...uint32) *planv0.Plan {
	p := &planv0.Plan{Header: &planv0.Header{Name: name, HardEndUnixNano: hard}}
	for _, c := range ceilings {
		p.Scenarios = append(p.Scenarios, &planv0.Scenario{InFlightCeiling: c})
	}
	return p
}

func operator() Identity { return Identity{Role: RoleOperator, Subject: "op"} }

func phaseOf(t *testing.T, m *Manager, runID string) Phase {
	t.Helper()
	ph, err := m.Phase(runID, operator())
	if err != nil {
		t.Fatalf("phase: %v", err)
	}
	return ph
}

func TestPhaseMachine(t *testing.T) {
	op := operator()
	open := func(t *testing.T, m *Manager) {
		t.Helper()
		if err := m.Open(op, testPlan("demo", int64(time.Minute), 1)); err != nil {
			t.Fatal(err)
		}
	}
	finish := func(t *testing.T, m *Manager) {
		t.Helper()
		open(t, m)
		if err := m.Start(op, "demo"); err != nil {
			t.Fatal(err)
		}
		if err := m.Finish(op, "demo"); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("happy", func(t *testing.T) {
		m := New(Options{Secret: testSecret, Dir: t.TempDir()})
		plan := testPlan("demo", int64(time.Minute), 2)
		if err := m.Open(op, plan); err != nil {
			t.Fatal(err)
		}
		sum, err := canonical.Digest(plan)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(plan.Header.ContentDigest, sum[:]) || len(plan.Header.ContentDigest) != 32 {
			t.Fatalf("digest not stamped")
		}
		if phaseOf(t, m, "demo") != PhaseValidated {
			t.Fatalf("phase %s", phaseOf(t, m, "demo"))
		}
		if err := m.Start(op, "demo"); err != nil {
			t.Fatal(err)
		}
		if err := m.Pause(op, "demo"); err != nil {
			t.Fatal(err)
		}
		if err := m.Resume(op, "demo"); err != nil {
			t.Fatal(err)
		}
		if err := m.Finish(op, "demo"); err != nil {
			t.Fatal(err)
		}
		if got := phaseOf(t, m, "demo"); got != PhaseCompleted {
			t.Fatalf("phase %s", got)
		}
	})

	cases := []struct {
		name string
		prep func(t *testing.T, m *Manager)
		act  func(m *Manager) error
		want Phase
	}{
		{"start closed", nil, func(m *Manager) error { return m.Start(op, "demo") }, PhaseCreated},
		{"pause validated", open, func(m *Manager) error { return m.Pause(op, "demo") }, PhaseValidated},
		{"resume validated", open, func(m *Manager) error { return m.Resume(op, "demo") }, PhaseValidated},
		{"finish validated", open, func(m *Manager) error { return m.Finish(op, "demo") }, PhaseValidated},
		{"abort closed", nil, func(m *Manager) error { return m.Abort(op, "demo") }, PhaseCreated},
		{"start completed", finish, func(m *Manager) error { return m.Start(op, "demo") }, PhaseCompleted},
		{"fail completed", finish, func(m *Manager) error { return m.Fail(op, "demo") }, PhaseCompleted},
		{"pause paused", func(t *testing.T, m *Manager) {
			open(t, m)
			if err := m.Start(op, "demo"); err != nil {
				t.Fatal(err)
			}
			if err := m.Pause(op, "demo"); err != nil {
				t.Fatal(err)
			}
		}, func(m *Manager) error { return m.Pause(op, "demo") }, PhasePaused},
		{"finish aborted", func(t *testing.T, m *Manager) {
			open(t, m)
			if err := m.Abort(op, "demo"); err != nil {
				t.Fatal(err)
			}
		}, func(m *Manager) error { return m.Finish(op, "demo") }, PhaseAborted},
		{"wrong run", open, func(m *Manager) error { return m.Start(op, "other") }, PhaseValidated},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := New(Options{Secret: testSecret, Dir: t.TempDir()})
			if tc.prep != nil {
				tc.prep(t, m)
			}
			if err := tc.act(m); err == nil {
				t.Fatal("expected error")
			}
			if got := phaseOf(t, m, "demo"); got != tc.want {
				t.Fatalf("phase %s want %s", got, tc.want)
			}
		})
	}

	t.Run("tick", func(t *testing.T) {
		m := New(Options{Secret: testSecret, Dir: t.TempDir()})
		if err := m.Open(op, testPlan("demo", int64(time.Second), 1)); err != nil {
			t.Fatal(err)
		}
		if err := m.Start(op, "demo"); err != nil {
			t.Fatal(err)
		}
		if err := m.Tick(time.Unix(0, 0)); err != nil {
			t.Fatal(err)
		}
		if got := phaseOf(t, m, "demo"); got != PhaseRunning {
			t.Fatalf("early tick phase %s", got)
		}
		if err := m.Tick(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		if got := phaseOf(t, m, "demo"); got != PhaseFinalizing {
			t.Fatalf("tick phase %s", got)
		}
		if err := m.Tick(time.Now().Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
		if got := phaseOf(t, m, "demo"); got != PhaseFinalizing {
			t.Fatalf("second tick phase %s", got)
		}
	})

	t.Run("tick paused", func(t *testing.T) {
		m := New(Options{Secret: testSecret, Dir: t.TempDir()})
		if err := m.Open(op, testPlan("demo", int64(time.Second), 1)); err != nil {
			t.Fatal(err)
		}
		if err := m.Start(op, "demo"); err != nil || m.Pause(op, "demo") != nil {
			t.Fatal("pause")
		}
		if err := m.Tick(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		if got := phaseOf(t, m, "demo"); got != PhaseFinalizing {
			t.Fatalf("phase %s", got)
		}
	})

	t.Run("digest mismatch", func(t *testing.T) {
		m := New(Options{Secret: testSecret, Dir: t.TempDir()})
		plan := testPlan("demo", int64(time.Second), 1)
		plan.Header.ContentDigest = bytes.Repeat([]byte{9}, 32)
		err := m.Open(op, plan)
		if err == nil {
			t.Fatal("expected mismatch")
		}
		if got := phaseOf(t, m, "demo"); got != PhaseCreated {
			t.Fatalf("phase %s", got)
		}
	})
}

func TestAssign(t *testing.T) {
	cases := []struct {
		workers   int
		scenarios int
		wantErr   bool
	}{
		{workers: 0, scenarios: 2, wantErr: true},
		{workers: 2, scenarios: 0, wantErr: true},
		{workers: -1, scenarios: 1, wantErr: true},
		{workers: 3, scenarios: 2},
		{workers: 2, scenarios: 4},
		{workers: 4, scenarios: 2},
		{workers: 1, scenarios: 1},
		{workers: 2, scenarios: 2},
	}
	for _, tc := range cases {
		got, err := Assign(tc.workers, tc.scenarios)
		if tc.wantErr {
			if err == nil {
				t.Fatalf("Assign(%d,%d) want error", tc.workers, tc.scenarios)
			}
			continue
		}
		if err != nil {
			t.Fatalf("Assign(%d,%d): %v", tc.workers, tc.scenarios, err)
		}
		wantLen := tc.workers
		if tc.scenarios > tc.workers {
			wantLen = tc.scenarios
		}
		if len(got) != wantLen {
			t.Fatalf("Assign(%d,%d) len %d", tc.workers, tc.scenarios, len(got))
		}
		if tc.workers < tc.scenarios {
			for i, a := range got {
				if a.WorkerSlot != uint32(i%tc.workers) || a.ScenarioIndex != uint32(i) || a.ShardID != 0 || a.ShardCount != 1 {
					t.Fatalf("Assign(%d,%d)[%d] = %+v", tc.workers, tc.scenarios, i, a)
				}
			}
			continue
		}
		groups := map[uint32]map[uint32]int{}
		for slot, a := range got {
			if a.WorkerSlot != uint32(slot) || a.ScenarioIndex != uint32(slot%tc.scenarios) {
				t.Fatalf("slot %d assignment %+v", slot, a)
			}
			if groups[a.ScenarioIndex] == nil {
				groups[a.ScenarioIndex] = map[uint32]int{}
			}
			groups[a.ScenarioIndex][a.ShardID]++
			if int(a.ShardCount) != len(filterScenario(got, a.ScenarioIndex)) {
				t.Fatalf("shard count %+v", a)
			}
		}
		for sc, shards := range groups {
			if len(shards) != len(filterScenario(got, sc)) {
				t.Fatalf("scenario %d shard ids not unique: %v", sc, shards)
			}
		}
	}
}

func filterScenario(asg []Assignment, scenario uint32) []Assignment {
	var out []Assignment
	for _, a := range asg {
		if a.ScenarioIndex == scenario {
			out = append(out, a)
		}
	}
	return out
}

func TestMerge(t *testing.T) {
	got := MergeCounters(
		map[string]uint64{"a": 1, "b": 2},
		nil,
		map[string]uint64{"a": 3, "c": 4},
	)
	want := map[string]uint64{"a": 4, "b": 2, "c": 4}
	if len(got) != len(want) {
		t.Fatalf("counters %#v", got)
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("key %s = %d", k, got[k])
		}
	}

	files, err := MergeFiles(
		[]FileDigest{{Path: "a.txt", Digest: "aaa"}, {Path: "b.txt", Digest: "bbb"}},
		[]FileDigest{{Path: "a.txt", Digest: "aaa"}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 2 {
		t.Fatalf("collapsed to %d", len(files))
	}
	_, err = MergeFiles(
		[]FileDigest{{Path: "evidence/counters.json", Digest: "one"}},
		[]FileDigest{{Path: "evidence/counters.json", Digest: "two"}},
	)
	if err == nil || !strings.Contains(err.Error(), "evidence/counters.json") {
		t.Fatalf("conflict error %v", err)
	}
}

func TestLeases(t *testing.T) {
	m := New(Options{Secret: testSecret, Dir: t.TempDir()})
	now := time.Unix(1_700_000_000, 0)
	tok, exp, err := m.Grant("r", "w", 0, 0, 1, time.Second, now)
	if err != nil {
		t.Fatal(err)
	}
	if tok != 1 {
		t.Fatalf("token %d", tok)
	}
	exp2, err := m.Renew("w", tok, now.Add(100*time.Millisecond))
	if err != nil || !exp2.After(exp) {
		t.Fatalf("renew %v exp %s -> %s", err, exp, exp2)
	}
	if _, err := m.Renew("w", tok-1, now.Add(200*time.Millisecond)); err == nil {
		t.Fatal("stale renew succeeded")
	}
	m.ExpireDue(now.Add(2 * time.Second))
	if _, err := m.Renew("w", tok, now.Add(2*time.Second)); err == nil {
		t.Fatal("renew after expiry succeeded")
	}
	ctx := incomingAuth(IssueToken(testSecret, RoleWorker, "w"))
	rejected, err := m.UploadEvidence(ctx, &workerv0.UploadEvidenceRequest{
		RunId: "r", WorkerId: "w",
		Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: []byte("stale")},
	})
	if err != nil || rejected.GetAccepted() {
		t.Fatalf("expired upload %+v %v", rejected, err)
	}
	if _, err := os.Stat(m.bundlePath("r", "w")); !os.IsNotExist(err) {
		t.Fatalf("expired upload wrote a file: %v", err)
	}
	tok2, _, err := m.Grant("r", "w2", 0, 0, 1, time.Second, now.Add(3*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if tok2 <= tok {
		t.Fatalf("token %d not greater than %d", tok2, tok)
	}

	wall := time.Now()
	tokA, _, err := m.Grant("r", "a", 1, 0, 1, time.Minute, wall)
	if err != nil {
		t.Fatal(err)
	}
	tokB, _, err := m.Grant("r", "b", 1, 0, 1, time.Minute, wall)
	if err != nil {
		t.Fatal(err)
	}
	ctxA := incomingAuth(IssueToken(testSecret, RoleWorker, "a"))
	old, err := m.UploadEvidence(ctxA, &workerv0.UploadEvidenceRequest{
		RunId: "r", WorkerId: "a",
		Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: []byte("old")},
	})
	if err != nil || old.GetAccepted() {
		t.Fatalf("released upload %+v %v token %d", old, err, tokA)
	}
	ctxB := incomingAuth(IssueToken(testSecret, RoleWorker, "b"))
	fresh, err := m.UploadEvidence(ctxB, &workerv0.UploadEvidenceRequest{
		RunId: "r", WorkerId: "b", FencingToken: tokB,
		Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: minimalBundle(t)},
	})
	if err != nil || !fresh.GetAccepted() {
		t.Fatalf("new grant upload %+v %v", fresh, err)
	}
}

func TestAuthAndLimits(t *testing.T) {
	forged := IssueToken(testSecret, RoleOperator, "ada")
	mac := []byte(forged)
	mac[len(mac)-1] = '0'
	if mac[len(forged)-1] == '0' {
		mac[len(mac)-1] = '1'
	}
	if _, err := ParseToken(testSecret, string(mac)); err == nil {
		t.Fatal("forged token accepted")
	} else if strings.Contains(err.Error(), testSecret) {
		t.Fatalf("error contains secret: %v", err)
	}
	if _, err := ParseToken("", "operator:a:ab"); err == nil {
		t.Fatal("empty secret")
	}
	if _, err := ParseToken(testSecret, ""); err == nil {
		t.Fatal("empty token")
	}

	viewer := Identity{Role: RoleViewer, Subject: "view"}
	worker := Identity{Role: RoleWorker, Subject: "w"}
	op := operator()
	m := New(Options{Secret: testSecret, Dir: t.TempDir()})
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(worker, plan); err == nil || strings.Contains(err.Error(), testSecret) {
		t.Fatalf("worker open: %v", err)
	}
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	if err := m.Start(viewer, "demo"); err == nil || !strings.Contains(err.Error(), "unauthorized") || strings.Contains(err.Error(), testSecret) {
		t.Fatalf("viewer start: %v", err)
	}
	if got := phaseOf(t, m, "demo"); got != PhaseValidated {
		t.Fatalf("phase after viewer start %s", got)
	}
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	if got := phaseOf(t, m, "demo"); got != PhaseRunning {
		t.Fatalf("operator start phase %s", got)
	}
	if _, err := m.Phase("demo", viewer); err != nil {
		t.Fatal(err)
	}

	overVU := New(Options{Secret: testSecret, Dir: t.TempDir(), Limits: Limits{MaxVirtualUsers: 10}})
	err := overVU.Open(op, testPlan("demo", int64(time.Minute), 8, 8))
	if err == nil || strings.Contains(err.Error(), testSecret) {
		t.Fatalf("vu limit: %v", err)
	}
	if got := phaseOf(t, overVU, "demo"); got != PhaseCreated {
		t.Fatalf("phase %s", got)
	}

	overTime := New(Options{Secret: testSecret, Dir: t.TempDir(), Limits: Limits{MaxDuration: time.Second}})
	err = overTime.Open(op, testPlan("demo", int64(2*time.Second), 1))
	if err == nil || strings.Contains(err.Error(), testSecret) {
		t.Fatalf("duration limit: %v", err)
	}
}

func TestExpectedWorkersAssignment(t *testing.T) {
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 3})
	op := operator()
	plan := testPlan("demo", int64(time.Second), 1, 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	want, err := Assign(3, 2)
	if err != nil {
		t.Fatal(err)
	}
	for i, sub := range []string{"a", "b", "c"} {
		tok := IssueToken(testSecret, RoleWorker, sub)
		resp, err := m.Register(incomingAuth(tok), &workerv0.RegisterRequest{
			RunId:             "demo",
			WorkerInstanceId:  sub,
			PlanContentDigest: sum[:],
		})
		if err != nil {
			t.Fatal(err)
		}
		if resp.GetBinding().GetHeartbeatIntervalNano() != int64(time.Second) {
			t.Fatalf("heartbeat %d", resp.GetBinding().GetHeartbeatIntervalNano())
		}
		if resp.GetBinding().GetScenarioIndex() != want[i].ScenarioIndex {
			t.Fatalf("scenario %d want %d", resp.GetBinding().GetScenarioIndex(), want[i].ScenarioIndex)
		}
		sc, sh, n, ok := m.WorkerAssignment(sub)
		if !ok || sc != want[i].ScenarioIndex || sh != want[i].ShardID || n != want[i].ShardCount {
			t.Fatalf("assignment %d,%d,%d ok %v want %+v", sc, sh, n, ok, want[i])
		}
	}
}

func TestWorkerGRPC(t *testing.T) {
	op := operator()
	dir := t.TempDir()
	m := New(Options{Secret: testSecret, Dir: dir, Limits: Limits{MaxWorkers: 2}})
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	client := bufClient(t, m)
	token := IssueToken(testSecret, RoleWorker, "w1")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	auth := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)

	_, err = client.Register(auth, &workerv0.RegisterRequest{
		RunId:             "demo",
		WorkerInstanceId:  "w1",
		PlanContentDigest: []byte{1, 2, 3},
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("bad digest: %v", err)
	}
	if err != nil && strings.Contains(err.Error(), testSecret) {
		t.Fatalf("secret in error: %v", err)
	}

	forged := IssueToken(testSecret, RoleWorker, "w1")
	fb := []byte(forged)
	fb[len(fb)-1] = '0'
	if forged[len(forged)-1] == '0' {
		fb[len(fb)-1] = '1'
	}
	_, err = client.Register(metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+string(fb)), &workerv0.RegisterRequest{
		RunId:             "demo",
		WorkerInstanceId:  "forged",
		PlanContentDigest: sum[:],
	})
	if status.Code(err) != codes.Unauthenticated || strings.Contains(err.Error(), testSecret) {
		t.Fatalf("forged register: %v", err)
	}

	reg, err := client.Register(auth, &workerv0.RegisterRequest{
		RunId:             "demo",
		WorkerInstanceId:  "w1",
		PlanContentDigest: sum[:],
	})
	if err != nil {
		t.Fatal(err)
	}
	if reg.GetWorkerId() != "w1" || reg.GetFencingToken() != 1 {
		t.Fatalf("register %+v", reg)
	}
	if reg.GetBinding().GetHeartbeatIntervalNano() != int64(time.Second) {
		t.Fatalf("interval %d", reg.GetBinding().GetHeartbeatIntervalNano())
	}

	sessCtx := metadata.AppendToOutgoingContext(auth, "worker-id", reg.GetWorkerId())
	stream, err := client.Session(sessCtx)
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&workerv0.SessionFrame{Frame: &workerv0.SessionFrame_Heartbeat{Heartbeat: &workerv0.WorkerHeartbeat{MonoNano: 7}}}); err != nil {
		t.Fatal(err)
	}
	ackFrame, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	ack := ackFrame.GetHeartbeatAck()
	if ack == nil || ack.GetMonoNano() != 7 || ack.GetLeaseExpiryUnixNano() <= time.Now().UnixNano() {
		t.Fatalf("ack %+v", ack)
	}
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	startFrame, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if startFrame.GetScenarioCommand().GetStart() == nil {
		t.Fatalf("frame %+v", startFrame)
	}
	if err := m.Finish(op, "demo"); err != nil {
		t.Fatal(err)
	}
	stopFrame, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if stopFrame.GetStop() == nil {
		t.Fatalf("stop frame %+v", stopFrame)
	}
	if got := phaseOf(t, m, "demo"); got != PhaseCompleted {
		t.Fatalf("phase %s", got)
	}
}

func TestUploadAndRevoke(t *testing.T) {
	op := operator()
	dir := t.TempDir()
	m := New(Options{Secret: testSecret, Dir: dir})
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	client := bufClient(t, m)
	token := IssueToken(testSecret, RoleWorker, "w1")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	auth := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
	reg, err := client.Register(auth, &workerv0.RegisterRequest{
		RunId: "demo", WorkerInstanceId: "w1", PlanContentDigest: sum[:],
	})
	if err != nil {
		t.Fatal(err)
	}
	uri, err := client.UploadEvidence(auth, &workerv0.UploadEvidenceRequest{
		RunId: "demo", WorkerId: "w1", FencingToken: reg.GetFencingToken(),
		Payload: &workerv0.UploadEvidenceRequest_BundleUri{BundleUri: "file:///tmp/nope"},
	})
	if err != nil || uri.GetAccepted() {
		t.Fatalf("uri %+v %v", uri, err)
	}
	payload := minimalBundle(t)
	up, err := client.UploadEvidence(auth, &workerv0.UploadEvidenceRequest{
		RunId: "demo", WorkerId: "w1", FencingToken: reg.GetFencingToken(),
		Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: payload},
	})
	if err != nil || !up.GetAccepted() {
		t.Fatalf("upload %+v %v", up, err)
	}
	digest := sha256.Sum256(payload)
	if !bytes.Equal(up.GetStoredManifestDigest(), digest[:]) {
		t.Fatalf("digest %x", up.GetStoredManifestDigest())
	}
	path := filepath.Join(dir, "demo", "workers", "w1", "bundle.bin")
	disk, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(disk, payload) {
		t.Fatalf("disk %q %v", disk, err)
	}
	m.Revoke("w1")
	again, err := client.UploadEvidence(auth, &workerv0.UploadEvidenceRequest{
		RunId: "demo", WorkerId: "w1",
		Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: []byte("changed")},
	})
	if err != nil || again.GetAccepted() {
		t.Fatalf("revoked upload %+v %v", again, err)
	}
	disk, err = os.ReadFile(path)
	if err != nil || !bytes.Equal(disk, payload) {
		t.Fatalf("file changed after revoke %q %v", disk, err)
	}
}

func TestMaxWorkers(t *testing.T) {
	op := operator()
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), Limits: Limits{MaxWorkers: 1}})
	plan := testPlan("demo", int64(time.Second), 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	client := bufClient(t, m)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	reg := func(subject string) error {
		tok := IssueToken(testSecret, RoleWorker, subject)
		auth := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+tok)
		_, err := client.Register(auth, &workerv0.RegisterRequest{
			RunId: "demo", WorkerInstanceId: subject, PlanContentDigest: sum[:],
		})
		return err
	}
	if err := reg("one"); err != nil {
		t.Fatal(err)
	}
	err = reg("two")
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("second register: %v", err)
	}
}

func TestRunWorkerBufconn(t *testing.T) {
	op := operator()
	dir := t.TempDir()
	m := New(Options{Secret: testSecret, Dir: dir})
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

	subject := "worker-a"
	token := IssueToken(testSecret, RoleWorker, subject)
	started := make(chan struct{})
	go func() {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if _, _, _, ok := m.WorkerAssignment(subject); ok {
				if err := m.Start(op, "demo"); err != nil {
					t.Errorf("start: %v", err)
				}
				close(started)
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Errorf("worker did not register")
	}()

	var saw run.Config
	exec := func(ctx context.Context, cfg run.Config) (run.Summary, error) {
		saw = cfg
		bundle := bundleDir(t)
		if err := os.WriteFile(filepath.Join(bundle, "note.txt"), []byte("hi"), 0o644); err != nil {
			return run.Summary{}, err
		}
		return run.Summary{BundleDir: bundle}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := RunWorker(ctx, WorkerConfig{
		Addr:      "passthrough:///bufnet",
		Plan:      plan,
		Token:     token,
		Resources: &workerv0.WorkerResources{CpuCores: 1},
		Dial:      func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) },
		Exec:      exec,
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	default:
		t.Fatal("start was not observed")
	}
	if saw.ShardID != 0 || saw.ShardCount != 1 || len(saw.Scenarios) != 0 || saw.AllowHighLoad || saw.Plan == nil {
		t.Fatalf("exec config %+v", saw)
	}
	if saw.HardEnd != time.Hour {
		t.Fatalf("hard end %s", saw.HardEnd)
	}
	path := filepath.Join(dir, "demo", "workers", subject, "bundle.bin")
	body, err := os.ReadFile(path)
	if err != nil || len(body) == 0 {
		t.Fatalf("bundle %d %v", len(body), err)
	}
}

func TestAbortSendsStop(t *testing.T) {
	op := operator()
	m := New(Options{Secret: testSecret, Dir: t.TempDir()})
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	sum, _ := canonical.Digest(plan)
	client := bufClient(t, m)
	token := IssueToken(testSecret, RoleWorker, "w1")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	auth := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token, "worker-id", "w1")
	if _, err := client.Register(auth, &workerv0.RegisterRequest{
		RunId: "demo", WorkerInstanceId: "w1", PlanContentDigest: sum[:],
	}); err != nil {
		t.Fatal(err)
	}
	stream, err := client.Session(auth)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Abort(op, "demo"); err != nil {
		t.Fatal(err)
	}
	var sawAbort, sawStop bool
	for i := 0; i < 2; i++ {
		frame, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if frame.GetScenarioCommand().GetAbort() != nil {
			sawAbort = true
		}
		if frame.GetStop() != nil {
			sawStop = true
		}
	}
	if !sawAbort || !sawStop {
		t.Fatalf("abort %v stop %v", sawAbort, sawStop)
	}
}

func bufClient(t *testing.T, m *Manager) workerv0.WorkerControlClient {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	go func() { _ = m.Serve(lis) }()
	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		m.Stop()
		_ = lis.Close()
	})
	return workerv0.NewWorkerControlClient(conn)
}

func incomingAuth(token string) context.Context {
	return metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer "+token))
}

func TestFewerWorkersCoverEveryScenario(t *testing.T) {
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 2})
	op := operator()
	plan := testPlan("demo", int64(time.Second), 1, 1, 1, 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[uint32]int{}
	for _, sub := range []string{"a", "b"} {
		tok := IssueToken(testSecret, RoleWorker, sub)
		resp, err := m.Register(incomingAuth(tok), &workerv0.RegisterRequest{
			RunId: "demo", WorkerInstanceId: sub, PlanContentDigest: sum[:],
		})
		if err != nil {
			t.Fatal(err)
		}
		if resp.GetBinding().GetShardCount() != 1 {
			t.Fatalf("shard count %d", resp.GetBinding().GetShardCount())
		}
		idxs := resp.GetBinding().GetScenarioIndices()
		if len(idxs) != 2 {
			t.Fatalf("%s scenarios %v", sub, idxs)
		}
		for _, sc := range idxs {
			seen[sc]++
		}
	}
	if len(seen) != 4 {
		t.Fatalf("coverage %v", seen)
	}
	for sc, n := range seen {
		if n != 1 || sc > 3 {
			t.Fatalf("scenario %d count %d", sc, n)
		}
	}
	tok := IssueToken(testSecret, RoleWorker, "c")
	_, err = m.Register(incomingAuth(tok), &workerv0.RegisterRequest{
		RunId: "demo", WorkerInstanceId: "c", PlanContentDigest: sum[:],
	})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("third worker: %v", err)
	}
}

func TestRunWorkerUsesBinding(t *testing.T) {
	op := operator()
	dir := t.TempDir()
	m := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 2})
	plan := testPlan("demo", int64(time.Minute), 1, 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	lis := bufconn.Listen(1 << 20)
	go func() { _ = m.Serve(lis) }()
	t.Cleanup(func() {
		m.Stop()
		_ = lis.Close()
	})
	token := IssueToken(testSecret, RoleWorker, "worker-a")
	go func() {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if _, _, _, ok := m.WorkerAssignment("worker-a"); ok {
				_ = m.Start(op, "demo")
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	var saw run.Config
	exec := func(ctx context.Context, cfg run.Config) (run.Summary, error) {
		saw = cfg
		return run.Summary{BundleDir: bundleDir(t)}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dial := func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }
	if err := RunWorker(ctx, WorkerConfig{Addr: "passthrough:///bufnet", Plan: plan, Token: token, Dial: dial, Exec: exec}); err != nil {
		t.Fatal(err)
	}
	if saw.ShardID != 0 || saw.ShardCount != 1 || len(saw.Scenarios) != 1 || saw.Scenarios[0] != 0 {
		t.Fatalf("binding not applied: %+v", saw)
	}
	if saw.HardEnd != time.Minute {
		t.Fatalf("hard end %s", saw.HardEnd)
	}
}

func TestStaleFencingTokenRejected(t *testing.T) {
	m := New(Options{Secret: testSecret, Dir: t.TempDir()})
	now := time.Now()
	tok, _, err := m.Grant("r", "w", 0, 0, 1, time.Minute, now)
	if err != nil {
		t.Fatal(err)
	}
	ctx := incomingAuth(IssueToken(testSecret, RoleWorker, "w"))
	stale, err := m.UploadEvidence(ctx, &workerv0.UploadEvidenceRequest{
		RunId: "r", WorkerId: "w", FencingToken: tok - 1,
		Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: []byte("no")},
	})
	if err != nil || stale.GetAccepted() || stale.GetRejectionReason() != "stale fencing token" {
		t.Fatalf("stale %+v %v", stale, err)
	}
	if _, err := os.Stat(m.bundlePath("r", "w")); !os.IsNotExist(err) {
		t.Fatalf("stale upload wrote a file: %v", err)
	}
	ok, err := m.UploadEvidence(ctx, &workerv0.UploadEvidenceRequest{
		RunId: "r", WorkerId: "w", FencingToken: tok,
		Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: minimalBundle(t)},
	})
	if err != nil || !ok.GetAccepted() {
		t.Fatalf("current token %+v %v", ok, err)
	}
}

func TestFinishMergesCounters(t *testing.T) {
	dir := t.TempDir()
	m := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 2})
	op := operator()
	plan := testPlan("demo", int64(time.Minute), 1, 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	planBytes := []byte("same-plan")
	for i, sub := range []string{"a", "b"} {
		tok := IssueToken(testSecret, RoleWorker, sub)
		resp, err := m.Register(incomingAuth(tok), &workerv0.RegisterRequest{
			RunId: "demo", WorkerInstanceId: sub, PlanContentDigest: sum[:],
		})
		if err != nil {
			t.Fatal(err)
		}
		body := zipBundle(t, map[string]uint64{"ops.completed": uint64(i + 1)}, planBytes)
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
	got := m.MergedCounters()
	if got["ops.completed"] != 3 {
		t.Fatalf("merged %v", got)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "demo", "merged", "counters.json"))
	if err != nil {
		t.Fatal(err)
	}
	var disk map[string]uint64
	if err := json.Unmarshal(raw, &disk); err != nil {
		t.Fatal(err)
	}
	if disk["ops.completed"] != 3 {
		t.Fatalf("disk %v", disk)
	}
}

func TestFinishRejectsPlanConflict(t *testing.T) {
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 2})
	op := operator()
	plan := testPlan("demo", int64(time.Minute), 1, 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Start(op, "demo"); err != nil {
		t.Fatal(err)
	}
	for i, sub := range []string{"a", "b"} {
		tok := IssueToken(testSecret, RoleWorker, sub)
		resp, err := m.Register(incomingAuth(tok), &workerv0.RegisterRequest{
			RunId: "demo", WorkerInstanceId: sub, PlanContentDigest: sum[:],
		})
		if err != nil {
			t.Fatal(err)
		}
		body := zipBundle(t, map[string]uint64{"ops.completed": 1}, []byte{byte(i)})
		up, err := m.UploadEvidence(incomingAuth(tok), &workerv0.UploadEvidenceRequest{
			RunId: "demo", WorkerId: sub, FencingToken: resp.GetFencingToken(),
			Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: body},
		})
		if err != nil || !up.GetAccepted() {
			t.Fatalf("upload %s %+v %v", sub, up, err)
		}
	}
	err = m.Finish(op, "demo")
	if err == nil || !strings.Contains(err.Error(), "plan.pb") {
		t.Fatalf("conflict: %v", err)
	}
	if got := phaseOf(t, m, "demo"); got != PhaseRunning {
		t.Fatalf("phase %s", got)
	}
}

func TestStartFailsWhenInboxFull(t *testing.T) {
	m := New(Options{Secret: testSecret, Dir: t.TempDir()})
	op := operator()
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	tok := IssueToken(testSecret, RoleWorker, "a")
	if _, err := m.Register(incomingAuth(tok), &workerv0.RegisterRequest{
		RunId: "demo", WorkerInstanceId: "a", PlanContentDigest: sum[:],
	}); err != nil {
		t.Fatal(err)
	}
	w := m.workers["a"]
	for i := 0; i < inboxDepth; i++ {
		w.inbox.push(stopFrame("pad"))
	}
	err = m.Start(op, "demo")
	if err == nil || !strings.Contains(err.Error(), "inbox full") {
		t.Fatalf("start: %v", err)
	}
	if got := phaseOf(t, m, "demo"); got != PhaseValidated {
		t.Fatalf("phase %s", got)
	}
}

func zipBundle(t *testing.T, counters map[string]uint64, plan []byte) []byte {
	t.Helper()
	raw, err := proto.Marshal(&evidencev0.Counters{Values: counters})
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	w, err := zw.Create("counters.pb")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(raw); err != nil {
		t.Fatal(err)
	}
	w, err = zw.Create("plan.pb")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(plan); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// minimalBundle is the smallest upload the controller accepts: a zip with
// counters.pb at its root.
func minimalBundle(t *testing.T) []byte {
	t.Helper()
	return zipBundle(t, map[string]uint64{"completed": 1}, []byte("plan"))
}

// bundleDir is an evidence directory holding only counters.pb, for fake
// executors.
func bundleDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	raw, err := proto.Marshal(&evidencev0.Counters{Values: map[string]uint64{"completed": 1}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "counters.pb"), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}
