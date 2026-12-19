package controller

import (
	"os"
	"testing"
	"time"

	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"github.com/dipjyotimetia/typhon/internal/canonical"
)

// Publishing an upload on a slow evidence volume must not hold the lock
// heartbeats and lease renewals need: a renewal waiting on a slow rename
// let a healthy worker's lease run out and its slot fail over.
func TestUploadCommitDoesNotBlockRenewals(t *testing.T) {
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 2})
	op := operator()
	plan := testPlan("demo", int64(time.Minute), 1)
	if err := m.Open(op, plan); err != nil {
		t.Fatal(err)
	}
	sum, _ := canonical.Digest(plan)
	reg := map[string]*workerv0.RegisterResponse{}
	for _, w := range []string{"a", "b"} {
		r, err := m.Register(incomingAuth(IssueToken(testSecret, RoleWorker, w)), &workerv0.RegisterRequest{RunId: "demo", WorkerInstanceId: w, PlanContentDigest: sum[:]})
		if err != nil {
			t.Fatal(err)
		}
		reg[w] = r
	}
	release := make(chan struct{})
	entered := make(chan struct{})
	renameFile = func(from, to string) error {
		close(entered)
		<-release
		return os.Rename(from, to)
	}
	defer func() { renameFile = os.Rename }()
	done := make(chan error, 1)
	go func() {
		up, err := m.UploadEvidence(incomingAuth(IssueToken(testSecret, RoleWorker, "a")), &workerv0.UploadEvidenceRequest{
			RunId: "demo", WorkerId: "a", FencingToken: reg["a"].GetFencingToken(),
			Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: minimalBundle(t)},
		})
		if err == nil && !up.GetAccepted() {
			err = os.ErrInvalid
		}
		done <- err
	}()
	<-entered
	renewed := make(chan error, 1)
	go func() {
		_, err := m.Renew("b", reg["b"].GetFencingToken(), time.Now())
		renewed <- err
	}()
	select {
	case err := <-renewed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		close(release)
		t.Fatal("a lease renewal waited for an upload's rename")
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("upload: %v", err)
	}
	if !m.slots[m.workers["a"].slot].uploaded {
		t.Fatal("slot not marked uploaded")
	}
}
