package controller

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The lifecycle errors are sentinels callers can match with errors.Is, and
// their text is unchanged, since the CLI prints it.
func TestLifecycleSentinelErrors(t *testing.T) {
	t.Parallel()
	op := Identity{Role: RoleOperator, Subject: "t"}
	m := New(Options{Secret: "sentinel-test-secret-0123456789abcdef-x", Dir: t.TempDir(), ExpectedWorkers: 1})

	err := m.Start(op, "s")
	if !errors.Is(err, ErrRunNotOpen) || err.Error() != "controller: run is not open" {
		t.Fatalf("Start before Open: %v", err)
	}
	if err := m.Open(op, testPlan("s", int64(time.Minute), 1)); err != nil {
		t.Fatal(err)
	}
	err = m.Start(op, "other")
	if !errors.Is(err, ErrUnknownRun) || err.Error() != "controller: unknown run" {
		t.Fatalf("Start of another run: %v", err)
	}
	if _, err := m.Phase("other", op); !errors.Is(err, ErrUnknownRun) {
		t.Fatalf("Phase of another run: %v", err)
	}
	err = m.Pause(op, "s")
	if !errors.Is(err, ErrIllegalTransition) || err.Error() != "controller: illegal transition validated -> paused" {
		t.Fatalf("Pause before Start: %v", err)
	}
}

// The token errors are exported sentinels too: Authorize, ParseToken and
// the lifecycle calls return them for errors.Is.
func TestAuthSentinelErrors(t *testing.T) {
	t.Parallel()
	secret := "sentinel-test-secret-0123456789abcdef-x"
	if _, err := ParseToken(secret, "viewer:v:00"); !errors.Is(err, ErrBadToken) {
		t.Fatalf("ParseToken of a forged token: %v", err)
	}
	viewer := Identity{Role: RoleViewer, Subject: "v"}
	if err := Authorize(viewer, ActionStart); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("Authorize viewer start: %v", err)
	}
	m := New(Options{Secret: secret, Dir: t.TempDir()})
	if err := m.Open(viewer, testPlan("s", int64(time.Minute), 1)); !errors.Is(err, ErrUnauthorized) || err.Error() != "unauthorized" {
		t.Fatalf("Open as viewer: %v", err)
	}
}

func TestSessionStreamSendMsgRejectsWrongType(t *testing.T) {
	t.Parallel()
	s := &sessionStream{}
	if err := s.SendMsg("not a frame"); err == nil {
		t.Fatal("SendMsg accepted a non-frame message")
	}
}

func TestDefaultLeaseTTLAndLeaseCheckEvery(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ hb, want time.Duration }{
		{0, 5 * time.Second},
		{-time.Second, 5 * time.Second},
		{time.Second, 5 * time.Second},
		{2 * time.Second, 6 * time.Second},
	} {
		if got := DefaultLeaseTTL(tc.hb); got != tc.want {
			t.Errorf("DefaultLeaseTTL(%s) = %s, want %s", tc.hb, got, tc.want)
		}
	}
	for _, tc := range []struct{ interval, want time.Duration }{
		{0, 50 * time.Millisecond},
		{100 * time.Millisecond, 50 * time.Millisecond},
		{time.Second, 250 * time.Millisecond},
	} {
		if got := leaseCheckEvery(tc.interval); got != tc.want {
			t.Errorf("leaseCheckEvery(%s) = %s, want %s", tc.interval, got, tc.want)
		}
	}
}

// The first worker fixes the fleet's engine build and data digest; a later
// worker that differs in either is refused, and one that sends neither
// (an older build) is not checked.
func TestRegisterHoldsFleetToFirstBuildAndData(t *testing.T) {
	t.Parallel()
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 4})
	plan := testPlan("fleet", int64(time.Minute), 1)
	if err := m.Open(operator(), plan); err != nil {
		t.Fatal(err)
	}
	sum, _ := canonical.Digest(plan)
	reg := func(worker, version string, data []byte) error {
		ctx := incomingAuth(IssueToken(testSecret, RoleWorker, worker))
		_, err := m.Register(ctx, &workerv0.RegisterRequest{
			RunId: "fleet", WorkerInstanceId: worker, PlanContentDigest: sum[:],
			EngineVersion: version, DataDigest: data,
		})
		return err
	}
	if err := reg("w1", "v1", []byte{1}); err != nil {
		t.Fatalf("first worker: %v", err)
	}
	if err := reg("w2", "v2", []byte{1}); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), `engine version "v2"`) {
		t.Fatalf("other build: %v", err)
	}
	if err := reg("w3", "v1", []byte{2}); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "data digest mismatch") {
		t.Fatalf("other data: %v", err)
	}
	if err := reg("w4", "", nil); err != nil {
		t.Fatalf("worker that reports neither: %v", err)
	}
}

// Regression: a Finish whose merged evidence could not be written returned
// an error and left the phase unchanged, but Report already returned the
// verdict, so a caller could exit with it although nothing was on disk.
func TestFailedFinishWriteLeavesNoVerdict(t *testing.T) {
	t.Parallel()
	// The evidence directory is a regular file, so the merged directory
	// under it cannot be created.
	notDir := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(notDir, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	m := New(Options{Secret: testSecret, Dir: t.TempDir()})
	op := operator()
	if err := m.Open(op, testPlan("w", int64(time.Minute), 1)); err != nil {
		t.Fatal(err)
	}
	// Open claims the run's directory, so the root breaks after it.
	m.dir = notDir
	if err := m.Start(op, "w"); err != nil {
		t.Fatal(err)
	}
	if err := m.Finish(op, "w"); err == nil {
		t.Fatal("Finish succeeded although the merged evidence cannot be written")
	}
	if ph := phaseOf(t, m, "w"); ph != PhaseRunning {
		t.Fatalf("phase %s after a failed Finish, want running", ph)
	}
	if rep, ok := m.Report(); ok {
		t.Fatalf("Report after a failed Finish: %+v", rep)
	}
	if got := m.MergedCounters(); len(got) != 0 {
		t.Fatalf("MergedCounters after a failed Finish: %v", got)
	}

	// The same run finishes once the directory is usable.
	m.dir = t.TempDir()
	if err := m.Finish(op, "w"); err != nil {
		t.Fatal(err)
	}
	if _, ok := m.Report(); !ok {
		t.Fatal("no verdict after a successful Finish")
	}
}

// The evidence directory is claimed with Mkdir when the run opens: a
// generated id that exists is drawn again, a given one is refused, and an
// unusable evidence root fails Open rather than the run's end.
func TestClaimEvidenceDir(t *testing.T) {
	dir := t.TempDir()
	ids := []string{"a", "a", "b"}
	gen := func() string { id := ids[0]; ids = ids[1:]; return id }
	if got, err := claimEvidenceDir(dir, "", gen); err != nil || got != "a" {
		t.Fatalf("first claim %q %v", got, err)
	}
	if got, err := claimEvidenceDir(dir, "", gen); err != nil || got != "b" {
		t.Fatalf("a taken id was not drawn again: %q %v", got, err)
	}
	if _, err := claimEvidenceDir(dir, "b", nil); err == nil || !strings.Contains(err.Error(), "never overwritten") {
		t.Fatalf("an existing given id: %v", err)
	}
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	m := New(Options{Secret: testSecret, Dir: file})
	if err := m.Open(operator(), testPlan("w", int64(time.Minute), 1)); err == nil {
		t.Fatal("Open succeeded on an evidence root that is a file")
	}
	if id := NewEvidenceID("r", time.Unix(0, 0)); len(id) != len("r-19700101T000000Z-")+8 {
		t.Fatalf("evidence id %q: want an 8 hex digit suffix", id)
	}
}
