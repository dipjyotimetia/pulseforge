package controller

import (
	"context"
	"testing"
	"time"

	workerv0 "github.com/dipjyotimetia/pulseforge/contracts/worker/v0"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// A Session whose worker stops heartbeating (a half-open connection, a
// frozen process) must end once the lease lapses, rather than hold its
// stream and goroutines open until the connection is noticed dead.
func TestSessionEndsWhenLeaseLapses(t *testing.T) {
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), LeaseTTL: 2 * time.Second})
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(operator(), plan); err != nil {
		t.Fatal(err)
	}
	client := bufClient(t, m)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	auth := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+IssueToken(testSecret, RoleWorker, "w"))
	sum := digestOf(t, plan)
	if _, err := client.Register(auth, &workerv0.RegisterRequest{RunId: "demo", WorkerInstanceId: "w", PlanContentDigest: sum[:]}); err != nil {
		t.Fatal(err)
	}
	stream, err := client.Session(auth)
	if err != nil {
		t.Fatal(err)
	}
	// No heartbeat is ever sent.
	began := time.Now()
	_, err = stream.Recv()
	if status.Code(err) != codes.Aborted {
		t.Fatalf("session after the lease lapsed: %v, want Aborted", err)
	}
	if d := time.Since(began); d > 5*time.Second {
		t.Fatalf("session ended %s after it opened, want about the 2s lease TTL", d)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.workers["w"].sessCancel != nil {
		t.Fatal("the ended session is still registered on its worker")
	}
}
