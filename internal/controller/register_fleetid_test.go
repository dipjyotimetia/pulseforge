package controller

import (
	"testing"
	"time"

	workerv0 "github.com/dipjyotimetia/pulseforge/contracts/worker/v0"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A registration that is refused (here: a join token minted with the
// wrong nonce, i.e. a leftover from an earlier run of the same name) must
// leave nothing behind: the fleet's engine version and data digest are
// pinned only by a worker that is granted a slot, so a refused caller can
// not lock legitimate workers out.
func TestRefusedRegisterDoesNotPinFleetIdentity(t *testing.T) {
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 2, JoinNonce: "nonce-good-0123456"})
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(operator(), plan); err != nil {
		t.Fatal(err)
	}
	sum, _ := canonical.Digest(plan)

	stale := incomingAuth(IssueJoinToken(testSecret, "demo", "nonce-old-0123456", time.Now().Add(time.Hour)))
	_, err := m.Register(stale, &workerv0.RegisterRequest{
		RunId: "demo", WorkerInstanceId: "old-pod", PlanContentDigest: sum[:],
		EngineVersion: "v0.9-old", DataDigest: []byte("old-data"),
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("stale join token: want PermissionDenied, got %v", err)
	}

	good := incomingAuth(IssueJoinToken(testSecret, "demo", "nonce-good-0123456", time.Now().Add(time.Hour)))
	_, err = m.Register(good, &workerv0.RegisterRequest{
		RunId: "demo", WorkerInstanceId: "pod-a", PlanContentDigest: sum[:],
		EngineVersion: "v1.0", DataDigest: []byte("data"),
	})
	if err != nil {
		t.Fatalf("legitimate worker refused after a refused registration pinned the fleet identity: %v", err)
	}
}
