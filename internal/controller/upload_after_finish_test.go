package controller

import (
	"testing"
	"time"

	workerv0 "github.com/dipjyotimetia/pulseforge/contracts/worker/v0"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
)

// A worker whose upload was in flight while the operator ran FinishPartial
// (or that uploads after any Finish) is told its evidence was accepted,
// and its bundle replaces the stored one, but the fleet verdict was
// already merged and published without it. The worker exits 0 believing
// its shard counted, while merged/ counts it as missing.
func TestUploadAfterFinishIsNotAccepted(t *testing.T) {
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
	fence := map[string]uint64{}
	for _, sub := range []string{"a", "b"} {
		tok := IssueToken(testSecret, RoleWorker, sub)
		resp, err := m.Register(incomingAuth(tok), &workerv0.RegisterRequest{
			RunId: "demo", WorkerInstanceId: sub, PlanContentDigest: sum[:],
		})
		if err != nil {
			t.Fatal(err)
		}
		fence[sub] = resp.GetFencingToken()
	}
	upload := func(sub string, n uint64) *workerv0.UploadEvidenceResponse {
		t.Helper()
		tok := IssueToken(testSecret, RoleWorker, sub)
		up, err := m.UploadEvidence(incomingAuth(tok), &workerv0.UploadEvidenceRequest{
			RunId: "demo", WorkerId: sub, FencingToken: fence[sub],
			Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: zipBundle(t, map[string]uint64{"ops.completed": n}, []byte("p"))},
		})
		if err != nil {
			t.Fatalf("upload %s: %v", sub, err)
		}
		return up
	}
	if up := upload("a", 1); !up.GetAccepted() {
		t.Fatalf("a: %+v", up)
	}
	if err := m.FinishPartial(op, "demo"); err != nil {
		t.Fatal(err)
	}
	if ph := phaseOf(t, m, "demo"); ph != PhaseCompleted {
		t.Fatalf("phase %s", ph)
	}
	up := upload("b", 5)
	merged := m.MergedCounters()["ops.completed"]
	if up.GetAccepted() {
		t.Fatalf("upload after the run completed was accepted, but the published fleet result does not include it (merged ops.completed=%d)", merged)
	}
}
