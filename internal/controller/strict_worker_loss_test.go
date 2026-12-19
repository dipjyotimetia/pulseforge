package controller

import (
	"os"
	"strings"
	"testing"
	"time"

	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
)

// lapse makes one worker's lease run out an hour ago.
func lapse(m *Manager, workerID string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if l := m.leases[workerID]; l != nil {
		l.expiry = time.Now().Add(-time.Hour)
	}
}

// abortReasons drains a worker's queued frames and returns the reasons of
// the AbortScenario commands among them.
func abortReasons(m *Manager, workerID string) []string {
	m.mu.Lock()
	w := m.workers[workerID]
	m.mu.Unlock()
	var out []string
	for {
		f, ok := w.inbox.pop()
		if !ok {
			return out
		}
		if a := f.GetScenarioCommand().GetAbort(); a != nil {
			out = append(out, a.GetReason())
		}
	}
}

// Issue #31 slice 2: in a strict execution a worker lost after Start is
// never replaced. The controller notices from the lease alone (no newcomer
// has to register), stops the rest of the fleet, stops waiting for the
// lost slot's upload, and the committed verdict is invalid (worker_lost).
func TestStrictWorkerLossStopsTheFleet(t *testing.T) {
	r := newStrictRun(t, t.TempDir(), "xlost", 2)
	r.register("a")
	r.register("b")
	if err := r.m.Start(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	abortReasons(r.m, "b") // drop the Start frames
	lapse(r.m, "a")
	if err := r.m.Tick(time.Now()); err != nil {
		t.Fatal(err)
	}
	if ph := r.m.Progress(time.Now()).Phase; ph != PhaseFinalizing {
		t.Fatalf("phase %s after a worker was lost, want %s", ph, PhaseFinalizing)
	}
	if got := abortReasons(r.m, "b"); len(got) != 1 || got[0] != "worker_lost" {
		t.Fatalf("healthy worker b got aborts %v, want [worker_lost]", got)
	}
	if p := r.m.Progress(time.Now()); p.Lost != 1 {
		t.Fatalf("progress lost %d, want 1", p.Lost)
	}
	// A replacement may not take the started slot.
	if _, err := r.m.Register(incomingAuth(IssueToken(testSecret, RoleWorker, "c")), &workerv0.RegisterRequest{
		RunId: r.id, WorkerInstanceId: "c", PlanContentDigest: r.sum,
	}); err == nil {
		t.Fatal("a replacement registered into a started strict run")
	}
	if up, err := r.upload("b", r.bundle(5)); err != nil || !up.GetAccepted() {
		t.Fatalf("b upload: %+v %v", up, err)
	}
	if err := r.m.FinishPartial(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	rep, _ := r.m.Report()
	if rep.ExitCode != 2 || !hasFailed(rep.Validity, "worker_lost") {
		t.Fatalf("verdict exit %d validity %+v, want 2 with worker_lost", rep.ExitCode, rep.Validity)
	}
	res, err := VerifyExecution(r.path())
	if err != nil || res.ExitCode != 2 {
		t.Fatalf("collect: %+v %v; want 2", res, err)
	}
}

// After the hard end a worker that uploaded and shut down is not a loss,
// and a slot without an upload follows the finish-grace rule: neither
// stops the run as worker_lost.
func TestStrictUploadedWorkerShutdownIsNotALoss(t *testing.T) {
	r := newStrictRun(t, t.TempDir(), "xdone", 2)
	r.register("a")
	r.register("b")
	if err := r.m.Start(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	if up, err := r.upload("a", r.bundle(5)); err != nil || !up.GetAccepted() {
		t.Fatalf("a upload: %+v %v", up, err)
	}
	lapse(r.m, "a")
	if err := r.m.Tick(time.Now()); err != nil {
		t.Fatal(err)
	}
	if p := r.m.Progress(time.Now()); p.Phase != PhaseRunning || p.Lost != 0 {
		t.Fatalf("an uploaded worker's lease ran out: phase %s lost %d, want running and 0", p.Phase, p.Lost)
	}
}

// The legacy profile keeps failing a lost slot over to a replacement; it
// does not stop the run.
func TestLegacyWorkerLossDoesNotStopTheRun(t *testing.T) {
	f := newFleet(t, testPlan("demo", int64(time.Minute), 1, 1), 2)
	if _, err := f.register("a"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.register("b"); err != nil {
		t.Fatal(err)
	}
	if err := f.m.Start(operator(), "demo"); err != nil {
		t.Fatal(err)
	}
	lapse(f.m, "a")
	if err := f.m.Tick(time.Now()); err != nil {
		t.Fatal(err)
	}
	if p := f.m.Progress(time.Now()); p.Phase != PhaseRunning || p.Lost != 0 {
		t.Fatalf("legacy run: phase %s lost %d, want running and 0", p.Phase, p.Lost)
	}
	if _, err := f.register("c"); err != nil {
		t.Fatalf("legacy replacement refused: %v", err)
	}
}

// After a worker loss, heartbeat answers keep telling the rest of the
// fleet to stop, so a worker that missed the AbortScenario frame does not
// load the target until the hard end.
func TestStrictWorkerLossHeartbeatsSayStop(t *testing.T) {
	r := newStrictRun(t, t.TempDir(), "xstop", 2)
	r.register("a")
	r.register("b")
	if err := r.m.Start(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	lapse(r.m, "a")
	if err := r.m.Tick(time.Now()); err != nil {
		t.Fatal(err)
	}
	r.m.mu.Lock()
	ack := &workerv0.HeartbeatAck{}
	r.m.desiredStateLocked(r.m.workers["b"], ack)
	r.m.mu.Unlock()
	if !ack.GetStop() || ack.GetStart() != nil {
		t.Fatalf("heartbeat ack after a loss: stop %v start %v, want stop and no start", ack.GetStop(), ack.GetStart())
	}
}

// A lease that runs out after the hard end, before Tick has moved the run
// to finalizing, is a missing upload (finish-grace rule), not a loss that
// aborts the fleet's graceful stop.
func TestStrictLeaseLapseAfterHardEndIsNotALoss(t *testing.T) {
	r := newStrictRun(t, t.TempDir(), "xlate", 2)
	r.register("a")
	r.register("b")
	if err := r.m.Start(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	lapse(r.m, "a")
	r.m.mu.Lock()
	after := r.m.startAt.Add(r.m.hardEnd + 500*time.Millisecond)
	r.m.mu.Unlock()
	if err := r.m.Tick(after); err != nil {
		t.Fatal(err)
	}
	p := r.m.Progress(after)
	r.m.mu.Lock()
	lost := r.m.workerLost
	r.m.mu.Unlock()
	if p.Lost != 0 || lost || p.Phase != PhaseFinalizing {
		t.Fatalf("lapse after the hard end: lost %d workerLost %v phase %s, want 0, false, finalizing", p.Lost, lost, p.Phase)
	}
}

// A slot whose upload is being written to disk is not lost when its lease
// runs out meanwhile: its evidence is arriving.
func TestStrictCommittingUploadIsNotALoss(t *testing.T) {
	r := newStrictRun(t, t.TempDir(), "xcommit", 2)
	r.register("a")
	r.register("b")
	if err := r.m.Start(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	r.m.mu.Lock()
	slot := r.m.workers["a"].slot
	r.m.slots[slot].committing = true
	r.m.mu.Unlock()
	lapse(r.m, "a")
	if err := r.m.Tick(time.Now()); err != nil {
		t.Fatal(err)
	}
	if p := r.m.Progress(time.Now()); p.Lost != 0 || p.Phase != PhaseRunning {
		t.Fatalf("committing slot: lost %d phase %s, want 0 and running", p.Lost, p.Phase)
	}
}

// With a lost-share tolerance a strict run keeps the rest of the fleet
// running when a worker is lost, and Finish judges the share the lost
// slot owned (here the plan's shape is unknown, so all of it: fail closed).
func TestStrictWorkerLossToleratedKeepsRunning(t *testing.T) {
	r := newStrictRun(t, t.TempDir(), "xtol", 2)
	r.m.maxLost = 0.5
	r.register("a")
	r.register("b")
	if err := r.m.Start(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	abortReasons(r.m, "b")
	lapse(r.m, "a")
	if err := r.m.Tick(time.Now()); err != nil {
		t.Fatal(err)
	}
	if p := r.m.Progress(time.Now()); p.Phase != PhaseRunning || p.Lost != 1 {
		t.Fatalf("phase %s lost %d, want running and 1", p.Phase, p.Lost)
	}
	if got := abortReasons(r.m, "b"); len(got) != 0 {
		t.Fatalf("healthy worker b was aborted: %v", got)
	}
	if up, err := r.upload("b", r.bundle(5)); err != nil || !up.GetAccepted() {
		t.Fatalf("b upload: %+v %v", up, err)
	}
	if err := r.m.FinishPartial(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	rep, _ := r.m.Report()
	if hasFailed(rep.Validity, "worker_lost") || hasFailed(rep.Validity, "missing_worker_evidence") || !hasFailed(rep.Validity, LostLoadShare) || rep.ExitCode != 2 {
		t.Fatalf("verdict exit %d validity %+v", rep.ExitCode, rep.Validity)
	}
	if res, err := VerifyExecution(r.path()); err != nil || res.ExitCode != 2 {
		t.Fatalf("collect: %+v %v; want 2", res, err)
	}
}

// collect accepts a pass with a missing slot only within the tolerance the
// execution was admitted with, and only with the lost share stated.
func TestStrictFinalLostShareCoverage(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	adm := &admissionRecord{ExecutionID: "x", PlanDigest: "d", Slots: 1}
	man := func(share float64) *finalManifest {
		return &finalManifest{Schema: finalSchema, ExecutionID: "x", PlanDigest: "d", ExitCode: 0, Verdict: "PASS",
			Slots: 1, MissingSlots: 1, Partial: true, LostLoadShare: share, Receipts: []uploadReceipt{}}
	}
	if err := checkFinal(root, adm, &startIntent{}, man(0.01)); err == nil {
		t.Fatal("pass with a missing slot and no admitted tolerance accepted")
	}
	adm.MaxLostShare = 0.05
	if err := checkFinal(root, adm, &startIntent{}, man(0.06)); err == nil {
		t.Fatal("pass beyond the admitted tolerance accepted")
	}
	if err := checkFinal(root, adm, &startIntent{}, man(0)); err == nil {
		t.Fatal("pass with a missing slot and no stated lost share accepted")
	}
	// Past the coverage rule it goes on to check the merged files, which
	// this fixture has none of.
	if err := checkFinal(root, adm, &startIntent{}, man(0.01)); err == nil || strings.Contains(err.Error(), "coverage") {
		t.Fatalf("tolerated pass refused for coverage: %v", err)
	}
}
