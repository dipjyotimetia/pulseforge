package controller

import (
	"context"
	"net"
	"testing"
	"time"

	workerv0 "github.com/dipjyotimetia/pulseforge/contracts/worker/v0"
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
	"github.com/dipjyotimetia/pulseforge/internal/engine/run"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// A join token registers any instance of its own run and hands back a worker
// token for that instance; it cannot do anything else.
func TestJoinTokenRegistersAndMintsWorkerToken(t *testing.T) {
	op := operator()
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 2})
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	sum, _ := canonical.Digest(plan)
	join := incomingAuth(IssueJoinToken(testSecret, "demo", "nonce-0", time.Now().Add(time.Hour)))

	if _, err := m.Register(join, &workerv0.RegisterRequest{RunId: "demo", PlanContentDigest: sum[:]}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("join without instance id: %v", err)
	}
	other := incomingAuth(IssueJoinToken(testSecret, "other-run", "nonce-0", time.Now().Add(time.Hour)))
	if _, err := m.Register(other, &workerv0.RegisterRequest{RunId: "demo", WorkerInstanceId: "pod-a", PlanContentDigest: sum[:]}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("join token for another run: %v", err)
	}

	reg, err := m.Register(join, &workerv0.RegisterRequest{RunId: "demo", WorkerInstanceId: "pod-a", PlanContentDigest: sum[:]})
	if err != nil {
		t.Fatal(err)
	}
	if reg.GetWorkerId() != "pod-a" {
		t.Fatalf("register %+v", reg)
	}
	minted, err := ParseToken(testSecret, reg.GetSessionToken())
	if err != nil || minted.Role != RoleWorker || minted.Subject != "pod-a" || minted.Run != "demo" || minted.Expiry.IsZero() {
		t.Fatalf("minted token %+v %v", minted, err)
	}
	// While pod-a's lease is live, the shared join token cannot take its
	// id over.
	if _, err := m.Register(join, &workerv0.RegisterRequest{RunId: "demo", WorkerInstanceId: "pod-a", PlanContentDigest: sum[:]}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("hijack of a live worker id: %v", err)
	}
	// The join token itself may not upload, and the minted token is bound
	// to its own instance.
	_, err = m.UploadEvidence(join, &workerv0.UploadEvidenceRequest{
		RunId: "demo", WorkerId: "pod-a", FencingToken: reg.GetFencingToken(),
		Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: minimalBundle(t)},
	})
	if status.Code(err) != codes.PermissionDenied && status.Code(err) != codes.Unauthenticated {
		t.Fatalf("join upload: %v", err)
	}
	up, err := m.UploadEvidence(incomingAuth(reg.GetSessionToken()), &workerv0.UploadEvidenceRequest{
		RunId: "demo", WorkerId: "pod-a", FencingToken: reg.GetFencingToken(),
		Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: minimalBundle(t)},
	})
	if err != nil || !up.GetAccepted() {
		t.Fatalf("minted token upload %+v %v", up, err)
	}

	// A minted token is scoped to its run: one from another run, or one
	// past its expiry, is refused.
	foreign := IssueScopedToken(testSecret, RoleWorker, "pod-a", "other-run", time.Now().Add(time.Hour))
	if _, err := m.UploadEvidence(incomingAuth(foreign), &workerv0.UploadEvidenceRequest{
		RunId: "demo", WorkerId: "pod-a", FencingToken: reg.GetFencingToken(),
		Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: minimalBundle(t)},
	}); err == nil {
		t.Fatal("a token minted for another run was accepted")
	}
	if _, err := ParseToken(testSecret, IssueScopedToken(testSecret, RoleWorker, "pod-a", "demo", time.Now().Add(-time.Second))); err == nil {
		t.Fatal("an expired token parsed")
	}

	// A worker token (not a join token) registering gets no session token.
	reg2, err := m.Register(incomingAuth(IssueToken(testSecret, RoleWorker, "pod-b")), &workerv0.RegisterRequest{RunId: "demo", WorkerInstanceId: "pod-b", PlanContentDigest: sum[:]})
	if err != nil {
		t.Fatal(err)
	}
	if reg2.GetSessionToken() != "" {
		t.Fatal("a worker token needs no session token")
	}
}

// RunWorker with a join token registers under its instance id and runs the
// session and upload on the token the controller minted.
func TestRunWorkerWithJoinToken(t *testing.T) {
	op := operator()
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 1, JoinNonce: "nonce-x"})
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
			if _, _, _, ok := m.WorkerAssignment("pod-x"); ok {
				_ = m.Start(op, "demo")
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	exec := func(ctx context.Context, cfg run.Config) (run.Summary, error) {
		return run.Summary{BundleDir: bundleDir(t)}, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := RunWorker(ctx, WorkerConfig{
		Addr:       "passthrough:///bufnet",
		Plan:       plan,
		Token:      IssueJoinToken(testSecret, "demo", "nonce-x", time.Now().Add(time.Hour)),
		InstanceID: "pod-x",
		Dial:       func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) },
		Exec:       exec,
	}); err != nil {
		t.Fatal(err)
	}
	// A nil error means the upload was accepted. The join token cannot
	// heartbeat or upload, so the session ran on the minted token.
	m.mu.Lock()
	w := m.workers["pod-x"]
	m.mu.Unlock()
	if w == nil || w.subject != "pod-x" {
		t.Fatalf("worker pod-x not bound: %+v", w)
	}
}
