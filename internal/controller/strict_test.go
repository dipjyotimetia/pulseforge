package controller

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	evidencev0 "github.com/dipjyotimetia/typhon/contracts/evidence/v0"
	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	"google.golang.org/protobuf/proto"
)

// strictBundle is a worker bundle as a strict worker writes it: counters,
// the plan it ran and run.json naming the execution.
func strictBundle(t *testing.T, plan *planv0.Plan, runID string, counters map[string]uint64) []byte {
	t.Helper()
	raw, err := proto.Marshal(&evidencev0.Counters{Values: counters})
	if err != nil {
		t.Fatal(err)
	}
	pb, err := proto.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	info, err := json.Marshal(map[string]any{"run_id": runID})
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for name, body := range map[string][]byte{"counters.pb": raw, "plan.pb": pb, "run.json": info} {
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

type strictRun struct {
	t     *testing.T
	m     *Manager
	dir   string
	id    string
	plan  *planv0.Plan
	sum   []byte
	fence map[string]uint64
}

func newStrictRun(t *testing.T, dir, id string, workers int) *strictRun {
	t.Helper()
	ceilings := make([]uint32, workers)
	for i := range ceilings {
		ceilings[i] = 1
	}
	plan := testPlan("demo", int64(time.Minute), ceilings...)
	m := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: workers, ExecutionID: id, Image: "img@sha256:" + strings.Repeat("a", 64)})
	if err := m.Open(operator(), plan); err != nil {
		t.Fatalf("open strict run %s: %v", id, err)
	}
	sum, err := canonical.Digest(plan)
	if err != nil {
		t.Fatal(err)
	}
	return &strictRun{t: t, m: m, dir: dir, id: id, plan: plan, sum: sum[:], fence: map[string]uint64{}}
}

func (r *strictRun) register(sub string, unprepared ...bool) {
	r.t.Helper()
	resp, err := r.m.Register(incomingAuth(IssueToken(testSecret, RoleWorker, sub)), &workerv0.RegisterRequest{
		RunId: r.id, WorkerInstanceId: sub, PlanContentDigest: r.sum,
	})
	if err != nil {
		r.t.Fatalf("register %s: %v", sub, err)
	}
	r.fence[sub] = resp.GetFencingToken()
	if len(unprepared) == 0 || !unprepared[0] {
		// This in-memory fixture stands in for a prepared worker session.
		r.m.mu.Lock()
		w := r.m.workers[sub]
		r.m.notePreparedLocked(w, w.sessGen, r.fence[sub], &workerv0.WorkerHeartbeat{
			ClockMeasured: true, PreparedFencingToken: r.fence[sub],
		})
		r.m.mu.Unlock()
	}
}

func (r *strictRun) upload(sub string, body []byte) (*workerv0.UploadEvidenceResponse, error) {
	return r.m.UploadEvidence(incomingAuth(IssueToken(testSecret, RoleWorker, sub)), &workerv0.UploadEvidenceRequest{
		RunId: r.id, WorkerId: sub, FencingToken: r.fence[sub],
		Payload: &workerv0.UploadEvidenceRequest_BundleBytes{BundleBytes: body},
	})
}

func (r *strictRun) bundle(n uint64) []byte {
	return strictBundle(r.t, r.plan, r.id, map[string]uint64{"ops.completed": n, "scheduled": n, "started": n})
}

func (r *strictRun) path(parts ...string) string {
	return filepath.Join(append([]string{r.dir, r.id}, parts...)...)
}

// Two strict executions of the same scenario keep the same plan digest
// but get their own run id and evidence directory: neither clears or
// writes the other's evidence, and the plan is not edited to tell them
// apart.
func TestStrictSameScenarioDistinctExecutions(t *testing.T) {
	dir := t.TempDir()
	a := newStrictRun(t, dir, "xa1", 1)
	a.register("w")
	if err := a.m.Start(operator(), "xa1"); err != nil {
		t.Fatal(err)
	}
	if up, err := a.upload("w", a.bundle(3)); err != nil || !up.GetAccepted() {
		t.Fatalf("upload a: %+v %v", up, err)
	}
	before := snapshotTree(t, a.path())
	b := newStrictRun(t, dir, "xb2", 1)
	if !bytes.Equal(a.sum, b.sum) {
		t.Fatal("same scenario, different plan digests")
	}
	if a.plan.GetHeader().GetName() != "demo" || b.plan.GetHeader().GetName() != "demo" {
		t.Fatal("strict Open renamed the plan")
	}
	if after := snapshotTree(t, a.path()); !equalTrees(before, after) {
		t.Fatalf("opening execution xb2 changed xa1's evidence:\nbefore %v\nafter  %v", before, after)
	}
	if _, err := os.Stat(filepath.Join(dir, "demo")); !os.IsNotExist(err) {
		t.Fatalf("strict runs wrote under the plan name: %v", err)
	}
	// The wire run id is the execution id: a worker naming the plan is refused.
	_, err := b.m.Register(incomingAuth(IssueToken(testSecret, RoleWorker, "w")), &workerv0.RegisterRequest{
		RunId: "demo", WorkerInstanceId: "w", PlanContentDigest: b.sum,
	})
	if err == nil {
		t.Fatal("strict run accepted the plan name as its run id")
	}
}

// Only one controller may ever admit an execution on a volume, even one
// that crashed after it claimed the directory but before it wrote the
// admission record. The claim is never released for a retry.
func TestStrictDuplicateAdmissionRefused(t *testing.T) {
	dir := t.TempDir()
	first := newStrictRun(t, dir, "xdup", 1)
	adm, err := os.ReadFile(first.path("admission.json"))
	if err != nil {
		t.Fatalf("no admission record: %v", err)
	}
	var rec map[string]any
	if err := json.Unmarshal(adm, &rec); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"execution_id", "plan_name", "plan_digest", "image", "slots", "owner", "hard_end_nano"} {
		if _, ok := rec[k]; !ok {
			t.Errorf("admission record has no %s: %s", k, adm)
		}
	}
	second := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 1, ExecutionID: "xdup"})
	if err := second.Open(operator(), testPlan("demo", int64(time.Minute), 1)); err == nil {
		t.Fatal("a second controller admitted the same execution")
	}
	if got, _ := os.ReadFile(first.path("admission.json")); !bytes.Equal(got, adm) {
		t.Fatal("refused admission changed the admission record")
	}
	// A claim without an admission record (crash between the two) is
	// still a claim.
	if err := os.MkdirAll(filepath.Join(dir, "xhalf"), 0o755); err != nil {
		t.Fatal(err)
	}
	third := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 1, ExecutionID: "xhalf"})
	if err := third.Open(operator(), testPlan("demo", int64(time.Minute), 1)); err == nil {
		t.Fatal("a claimed execution directory was admitted again")
	}
}

func TestStrictOpenNeedsEvidenceDirAndValidID(t *testing.T) {
	for _, o := range []Options{
		{Secret: testSecret, ExpectedWorkers: 1, ExecutionID: "xok"},
		{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 1, ExecutionID: "Bad_ID"},
		{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 1, ExecutionID: "../x"},
	} {
		m := New(o)
		if err := m.Open(operator(), testPlan("demo", int64(time.Minute), 1)); err == nil {
			t.Errorf("strict Open accepted %+v", o)
		}
	}
}

// The start-intent marker is durable before any worker can see Start: if
// it cannot be written, Start fails, the run stays validated and no
// StartScenario is queued or repeated on heartbeats.
func TestStrictStartIntentBeforeStart(t *testing.T) {
	r := newStrictRun(t, t.TempDir(), "xstart", 1)
	r.register("w")
	orig := linkFile
	linkFile = func(old, new string) error {
		if filepath.Base(new) == startIntentFile {
			return errors.New("disk full")
		}
		return orig(old, new)
	}
	err := r.m.Start(operator(), r.id)
	linkFile = orig
	if err == nil {
		t.Fatal("Start succeeded without a durable start intent")
	}
	if ph := phaseOf(t, r.m, r.id); ph != PhaseValidated {
		t.Fatalf("phase %s after a failed start intent", ph)
	}
	r.m.mu.Lock()
	w := r.m.workers["w"]
	queued := w.inbox.len()
	var ack workerv0.HeartbeatAck
	r.m.desiredStateLocked(w, &ack)
	r.m.mu.Unlock()
	if queued != 0 || ack.GetStart() != nil {
		t.Fatalf("start visible without intent: %d frames queued, ack start %v", queued, ack.GetStart())
	}
	if _, err := os.Stat(r.path(startIntentFile)); !os.IsNotExist(err) {
		t.Fatalf("intent file: %v", err)
	}
	if err := r.m.Start(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(r.path(startIntentFile)); err != nil {
		t.Fatalf("no start intent after Start: %v", err)
	}
}

// The first accepted bundle of a slot is committed with a receipt. An
// identical retry (a lost acknowledgment) gets the stored receipt back,
// before and during finalization and after completion, and is counted
// once; different bytes never overwrite it.
func TestStrictUploadReceipts(t *testing.T) {
	r := newStrictRun(t, t.TempDir(), "xup", 2)
	r.register("a")
	r.register("b")
	if err := r.m.Start(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	first := r.bundle(5)
	up, err := r.upload("a", first)
	if err != nil || !up.GetAccepted() {
		t.Fatalf("upload: %+v %v", up, err)
	}
	want := sha256.Sum256(first)
	if !bytes.Equal(up.GetStoredManifestDigest(), want[:]) {
		t.Fatal("receipt digest is not the bundle's sha256")
	}
	slot := r.slotOf("a")
	zipPath := r.path("workers", slotName(slot)+".zip")
	receiptPath := r.path("workers", slotName(slot)+".receipt.json")
	stored, err := os.ReadFile(zipPath)
	if err != nil || !bytes.Equal(stored, first) {
		t.Fatalf("committed bundle: %v", err)
	}
	receipt, err := os.ReadFile(receiptPath)
	if err != nil {
		t.Fatalf("no receipt: %v", err)
	}
	// Identical retry: same receipt, nothing rewritten.
	again, err := r.upload("a", first)
	if err != nil || !again.GetAccepted() || !bytes.Equal(again.GetStoredManifestDigest(), want[:]) {
		t.Fatalf("identical retry: %+v %v", again, err)
	}
	// Different bytes for the committed slot are refused.
	other, err := r.upload("a", r.bundle(9))
	if err == nil && other.GetAccepted() {
		t.Fatal("different bytes replaced a committed slot")
	}
	if got, _ := os.ReadFile(zipPath); !bytes.Equal(got, first) {
		t.Fatal("committed bundle was overwritten")
	}
	if got, _ := os.ReadFile(receiptPath); !bytes.Equal(got, receipt) {
		t.Fatal("receipt was rewritten")
	}
	// A bundle for another plan or execution never commits.
	wrongPlan := strictBundle(t, testPlan("other", int64(time.Minute), 1), r.id, map[string]uint64{"ops.completed": 1})
	if up, err := r.upload("b", wrongPlan); err == nil && up.GetAccepted() {
		t.Fatal("bundle of another plan accepted")
	}
	wrongRun := strictBundle(t, r.plan, "xother", map[string]uint64{"ops.completed": 1})
	if up, err := r.upload("b", wrongRun); err == nil && up.GetAccepted() {
		t.Fatal("bundle of another execution accepted")
	}
	if up, err := r.upload("b", r.bundle(2)); err != nil || !up.GetAccepted() {
		t.Fatalf("b: %+v %v", up, err)
	}
	// Retry during finalization, after the lease ran out.
	if err := r.m.Tick(time.Now().Add(2 * time.Minute)); err != nil {
		t.Fatal(err)
	}
	if ph := phaseOf(t, r.m, r.id); ph != PhaseFinalizing {
		t.Fatalf("phase %s", ph)
	}
	if up, err := r.upload("a", first); err != nil || !up.GetAccepted() {
		t.Fatalf("identical retry while finalizing: %+v %v", up, err)
	}
	if err := r.m.Finish(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	if up, err := r.upload("a", first); err != nil || !up.GetAccepted() {
		t.Fatalf("identical retry after completion: %+v %v", up, err)
	}
	if got := r.m.MergedCounters()["ops.completed"]; got != 7 {
		t.Fatalf("merged ops.completed %d, want 7 (each slot once)", got)
	}
}

func (r *strictRun) slotOf(sub string) int {
	r.m.mu.Lock()
	defer r.m.mu.Unlock()
	return r.m.workers[sub].slot
}

// A stale holder cannot commit a slot it no longer holds.
func TestStrictUploadNeedsLiveFence(t *testing.T) {
	r := newStrictRun(t, t.TempDir(), "xfence", 1)
	r.register("a")
	if err := r.m.Start(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	r.fence["a"]++
	if up, err := r.upload("a", r.bundle(1)); err == nil && up.GetAccepted() {
		t.Fatal("stale fence accepted")
	}
	if _, err := os.Stat(r.path("workers", slotName(0)+".receipt.json")); !os.IsNotExist(err) {
		t.Fatalf("stale upload left a receipt: %v", err)
	}
}

// The final manifest is published last and the verifier recomputes it:
// a complete passing run verifies as 0, a tampered or missing result is
// never a pass, and a run that never wrote a start intent is a proven
// pre-start failure (3).
func TestStrictFinalManifestAndVerify(t *testing.T) {
	r := newStrictRun(t, t.TempDir(), "xfinal", 1)
	if res, err := VerifyExecution(r.path()); err != nil || res.ExitCode != 3 {
		t.Fatalf("admitted, never started: %+v %v; want 3", res, err)
	}
	r.register("w")
	if err := r.m.Start(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	if res, err := VerifyExecution(r.path()); err != nil || res.ExitCode != 2 {
		t.Fatalf("started, no final commit: %+v %v; want 2", res, err)
	}
	if up, err := r.upload("w", r.bundle(4)); err != nil || !up.GetAccepted() {
		t.Fatalf("upload: %+v %v", up, err)
	}
	if err := r.m.Tick(time.Now().Add(2 * time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := r.m.Finish(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	rep, _ := r.m.Report()
	res, err := VerifyExecution(r.path())
	if err != nil {
		t.Fatal(err)
	}
	if res.ExitCode != rep.ExitCode || res.ExecutionID != r.id {
		t.Fatalf("verify %+v, controller verdict %d", res, rep.ExitCode)
	}
	if _, err := os.Stat(r.path(finalManifestFile)); err != nil {
		t.Fatal(err)
	}
	// Tamper with a merged file.
	sumPath := r.path("merged", "summary.json")
	orig, err := os.ReadFile(sumPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sumPath, append(orig, ' '), 0o644); err != nil {
		t.Fatal(err)
	}
	if res, err := VerifyExecution(r.path()); err != nil || res.ExitCode != 2 {
		t.Fatalf("tampered summary: %+v %v; want 2", res, err)
	}
	if err := os.WriteFile(sumPath, orig, 0o644); err != nil {
		t.Fatal(err)
	}
	// Tamper with a committed bundle.
	zipPath := r.path("workers", slotName(0)+".zip")
	if err := os.WriteFile(zipPath, []byte("PK junk"), 0o644); err != nil {
		t.Fatal(err)
	}
	if res, err := VerifyExecution(r.path()); err != nil || res.ExitCode != 2 {
		t.Fatalf("tampered bundle: %+v %v; want 2", res, err)
	}
	if _, err := VerifyExecution(filepath.Join(r.dir, "nope")); err == nil {
		t.Fatal("a missing execution directory is a collection error, not a verdict")
	}
}

// A partial finish commits an explicitly invalid result: never a pass.
func TestStrictPartialFinishIsInvalid(t *testing.T) {
	r := newStrictRun(t, t.TempDir(), "xpart", 2)
	r.register("a")
	r.register("b")
	if err := r.m.Start(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	if up, err := r.upload("a", r.bundle(1)); err != nil || !up.GetAccepted() {
		t.Fatalf("upload: %+v %v", up, err)
	}
	if err := r.m.FinishPartial(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	res, err := VerifyExecution(r.path())
	if err != nil || res.ExitCode != 2 {
		t.Fatalf("partial: %+v %v; want 2", res, err)
	}
}

// A strict fleet runs the controller's build on the submitted data: a
// worker of another build, with other data, or reporting no data digest
// when the run has data, is refused.
func TestStrictRegisterChecksBuildAndData(t *testing.T) {
	plan := testPlan("demo", int64(time.Minute), 1)
	data := bytes.Repeat([]byte{7}, 32)
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 1, ExecutionID: "xdata", EngineVersion: "v1", DataDigest: data})
	if err := m.Open(operator(), plan); err != nil {
		t.Fatal(err)
	}
	sum, _ := canonical.Digest(plan)
	reg := func(version string, digest []byte) error {
		_, err := m.Register(incomingAuth(IssueToken(testSecret, RoleWorker, "w")), &workerv0.RegisterRequest{
			RunId: "xdata", WorkerInstanceId: "w", PlanContentDigest: sum[:], EngineVersion: version, DataDigest: digest,
		})
		return err
	}
	if reg("v2", data) == nil {
		t.Error("other build accepted")
	}
	if reg("", data) == nil {
		t.Error("worker without a build accepted")
	}
	if reg("v1", bytes.Repeat([]byte{8}, 32)) == nil {
		t.Error("other data accepted")
	}
	if reg("v1", nil) == nil {
		t.Error("worker without a data digest accepted")
	}
	if err := reg("v1", data); err != nil {
		t.Errorf("matching worker refused: %v", err)
	}
}

func snapshotTree(t *testing.T, root string) map[string]string {
	t.Helper()
	out := map[string]string{}
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		sum := sha256.Sum256(b)
		out[p] = string(sum[:])
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func equalTrees(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// A write that fails between the bundle and its receipt (a full disk, a
// crash) leaves the slot uncommitted: the worker's retry of the same
// bytes completes it, and other bytes cannot take it over.
func TestStrictUploadWriteFailureThenRetry(t *testing.T) {
	r := newStrictRun(t, t.TempDir(), "xdisk", 1)
	r.register("w")
	if err := r.m.Start(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	body := r.bundle(3)
	orig := linkFile
	linkFile = func(old, new string) error {
		if strings.HasSuffix(new, receiptSuffix) {
			return errors.New("no space left on device")
		}
		return orig(old, new)
	}
	_, err := r.upload("w", body)
	linkFile = orig
	if err == nil {
		t.Fatal("upload whose receipt was not written reported success")
	}
	if p := r.m.Progress(time.Now()); p.Uploaded != 0 {
		t.Fatalf("slot counted as uploaded without a receipt: %+v", p)
	}
	if up, err := r.upload("w", r.bundle(4)); err == nil && up.GetAccepted() {
		t.Fatal("other bytes completed a half-written slot")
	}
	if up, err := r.upload("w", body); err != nil || !up.GetAccepted() {
		t.Fatalf("retry of the same bytes: %+v %v", up, err)
	}
	if p := r.m.Progress(time.Now()); p.Uploaded != 1 {
		t.Fatalf("slot not counted after the retry: %+v", p)
	}
}

// A controller that dies mid-merge (here: final.json cannot be published)
// leaves no committed result, so the execution is invalid, never a pass,
// even though merged/ already holds a passing summary.
func TestStrictMergeFailureIsNotAPass(t *testing.T) {
	r := newStrictRun(t, t.TempDir(), "xmerge", 1)
	r.register("w")
	if err := r.m.Start(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	if up, err := r.upload("w", r.bundle(2)); err != nil || !up.GetAccepted() {
		t.Fatalf("upload: %+v %v", up, err)
	}
	orig := linkFile
	linkFile = func(old, new string) error {
		if filepath.Base(new) == finalManifestFile {
			return errors.New("controller killed")
		}
		return orig(old, new)
	}
	err := r.m.Finish(operator(), r.id)
	linkFile = orig
	if err == nil {
		t.Fatal("Finish reported success without a final manifest")
	}
	if _, ok := r.m.Report(); ok {
		t.Fatal("a verdict was published without a final manifest")
	}
	if _, err := os.Stat(r.path("merged", "summary.json")); err != nil {
		t.Fatalf("merged summary: %v", err)
	}
	res, err := VerifyExecution(r.path())
	if err != nil || res.ExitCode != 2 || res.Committed {
		t.Fatalf("merge died before commit: %+v %v; want 2", res, err)
	}
	// The controller (still alive here) can finish again and commit.
	if err := r.m.Finish(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	if res, err := VerifyExecution(r.path()); err != nil || !res.Committed {
		t.Fatalf("after a second finish: %+v %v", res, err)
	}
}

func TestStrictStartRefusesMissingAndExpiredSlotsBeforeIntent(t *testing.T) {
	r := newStrictRun(t, t.TempDir(), "xroster", 2)
	r.register("a")
	refuse := func() {
		t.Helper()
		if err := r.m.Start(operator(), r.id); err == nil {
			t.Fatal("strict start accepted an incomplete live roster")
		}
		if _, err := os.Stat(r.path(startIntentFile)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("strict preflight wrote an intent: %v", err)
		}
	}
	refuse()
	r.register("b")
	lapse(r.m, "b")
	refuse()
}

func TestStrictStartChecksRosterAgainWhenLeaseExpiresDuringIntentSync(t *testing.T) {
	r := newStrictRun(t, t.TempDir(), "xexpired", 1)
	r.register("a")
	orig := linkFile
	t.Cleanup(func() { linkFile = orig })
	linkFile = func(old, new string) error {
		if filepath.Base(new) == startIntentFile {
			lapse(r.m, "a")
		}
		return orig(old, new)
	}
	if err := r.m.Start(operator(), r.id); err == nil {
		t.Fatal("start crossed a lease expiry")
	}
	if ph := phaseOf(t, r.m, r.id); ph != PhaseValidated {
		t.Fatalf("phase = %s", ph)
	}
	if res, err := VerifyExecution(r.path()); err != nil || res.ExitCode != 2 || res.Committed {
		t.Fatalf("durable intent without verified result must be invalid: %+v %v", res, err)
	}
}

func TestStrictVerifierRejectsConflictingOrIncompleteRecords(t *testing.T) {
	r := newStrictRun(t, t.TempDir(), "xfacts", 1)
	r.register("a")
	if err := r.m.Start(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	if up, err := r.upload("a", r.bundle(3)); err != nil || !up.GetAccepted() {
		t.Fatalf("upload: %+v %v", up, err)
	}
	if err := r.m.Tick(time.Now().Add(2 * time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := r.m.Finish(operator(), r.id); err != nil {
		t.Fatal(err)
	}
	read := func(name string) []byte {
		t.Helper()
		b, err := os.ReadFile(r.path(name))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	write := func(name string, b []byte) {
		t.Helper()
		if err := os.WriteFile(r.path(name), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	mustReject := func(t *testing.T) {
		t.Helper()
		if got, err := VerifyExecution(r.path()); err != nil || got.ExitCode != 2 || got.Committed {
			t.Fatalf("bad evidence was not rejected: %+v %v", got, err)
		}
	}
	orig := read(finalManifestFile)
	for name, mutate := range map[string]func(*finalManifest){
		"omitted summary": func(man *finalManifest) {
			var files []finalFile
			for _, f := range man.Files {
				if f.Path != "merged/summary.json" {
					files = append(files, f)
				}
			}
			man.Files = files
		},
		"duplicate path": func(man *finalManifest) { man.Files = append(man.Files, man.Files[0]) },
		"path alias": func(man *finalManifest) {
			f := man.Files[0]
			f.Path = "merged/../" + f.Path
			man.Files = append(man.Files, f)
		},
		"summary and final disagree": func(man *finalManifest) {
			if man.ExitCode == 0 {
				man.ExitCode, man.Verdict = 1, "FAIL"
			} else {
				man.ExitCode, man.Verdict = 0, "PASS"
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			var man finalManifest
			if err := json.Unmarshal(orig, &man); err != nil {
				t.Fatal(err)
			}
			mutate(&man)
			raw, err := json.Marshal(man)
			if err != nil {
				t.Fatal(err)
			}
			write(finalManifestFile, raw)
			mustReject(t)
		})
	}
	t.Run("invalid field must not silently become zero", func(t *testing.T) {
		var obj map[string]any
		if err := json.Unmarshal(orig, &obj); err != nil {
			t.Fatal(err)
		}
		obj["exit_code"] = "unknown"
		raw, err := json.Marshal(obj)
		if err != nil {
			t.Fatal(err)
		}
		write(finalManifestFile, raw)
		mustReject(t)
	})
	write(finalManifestFile, orig)
	if err := os.Remove(r.path(admissionFile)); err != nil {
		t.Fatal(err)
	}
	mustReject(t)
}
