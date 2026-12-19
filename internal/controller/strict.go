package controller

// The strict profile (Options.ExecutionID) keeps one execution's evidence
// recoverable from its evidence volume after the controller and the CI job
// that launched it are gone, and never lets a crash or a retry turn into a
// pass. Under <evidence dir>/<execution id>/ it publishes, each file once
// and never overwritten:
//
//	admission.json      the claim's admission record (Open)
//	start-intent.json   written before any worker can see Start
//	workers/slot-NNN.zip and slot-NNN.receipt.json
//	                    the first accepted bundle of each slot, then its receipt
//	merged/             the merged evidence, as in the legacy layout
//	final.json          the final manifest, published last
//
// The execution directory itself is the claim: Open creates it with one
// mkdir, which fails if it exists, so two controllers can never admit the
// same execution on one volume. The claim is never released.
//
// VerifyExecution reads such a directory (or an exported copy of it) and
// says which exit code the evidence supports; see its result precedence.

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
	workerv0 "github.com/dipjyotimetia/typhon/contracts/worker/v0"
	"github.com/dipjyotimetia/typhon/internal/canonical"
	runsummary "github.com/dipjyotimetia/typhon/internal/engine/summary"
	"github.com/dipjyotimetia/typhon/internal/execid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Files of a strict execution directory.
const (
	admissionFile     = "admission.json"
	startIntentFile   = "start-intent.json"
	finalManifestFile = "final.json"
	receiptSuffix     = ".receipt.json"
	bundleSuffix      = ".zip"
	// stagePrefix names temporary files before they are linked into place.
	stagePrefix = ".stage-"
)

// Schemas of the strict records. A reader refuses a schema it does not know.
const (
	admissionSchema = "typhon.execution.admission/v1"
	intentSchema    = "typhon.execution.start-intent/v1"
	receiptSchema   = "typhon.execution.receipt/v1"
	finalSchema     = "typhon.execution.final/v1"
)

// linkFile publishes a staged file under its final name. A hard link
// fails when the name exists, so a published file is never replaced.
// Tests replace it to make a publication fail.
var linkFile = os.Link

// errSlotConflict: the slot already holds other committed bytes.
var errSlotConflict = errors.New("slot evidence already committed with other bytes")

func slotName(slot int) string { return fmt.Sprintf("slot-%03d", slot) }

// admissionRecord is admission.json.
type admissionRecord struct {
	Schema           string `json:"schema"`
	ExecutionID      string `json:"execution_id"`
	PlanName         string `json:"plan_name"`
	PlanDigest       string `json:"plan_digest"`
	DataDigest       string `json:"data_digest,omitempty"`
	Image            string `json:"image"`
	EngineVersion    string `json:"engine_version,omitempty"`
	Slots            int    `json:"slots"`
	Owner            string `json:"owner"`
	AdmittedUnixNano int64  `json:"admitted_unix_nano"`
	HardEndNano      int64  `json:"hard_end_nano"`
	// MaxLostShare is the lost-worker tolerance the execution was
	// admitted with (Options.MaxLostShare); absent is none. It is bound
	// here, before any load, so a result cannot be judged against a
	// tolerance chosen afterwards.
	MaxLostShare float64 `json:"max_lost_share,omitempty"`
}

// startIntent is start-intent.json. Once it exists the execution may have
// sent load, so it can no longer be retried or called a setup failure.
type startIntent struct {
	Schema          string      `json:"schema"`
	ExecutionID     string      `json:"execution_id"`
	WrittenUnixNano int64       `json:"written_unix_nano"`
	PreparedRoster  []startSlot `json:"prepared_roster,omitempty"`
	// ScheduledStartUnixNano is the shared start instant on the
	// controller's clock, so a controller that resumes the execution
	// (Options.Resume) knows the run's window. Absent in intents of older
	// builds, which cannot be resumed.
	ScheduledStartUnixNano int64 `json:"scheduled_start_unix_nano,omitempty"`
}

type startSlot struct {
	Slot     int    `json:"slot"`
	WorkerID string `json:"worker_id"`
	Fence    uint64 `json:"fence"`
}

// uploadReceipt is workers/slot-NNN.receipt.json: the committed bundle of
// one logical slot.
type uploadReceipt struct {
	Schema            string `json:"schema"`
	ExecutionID       string `json:"execution_id"`
	Slot              int    `json:"slot"`
	WorkerID          string `json:"worker_id"`
	Fence             uint64 `json:"fence"`
	SHA256            string `json:"sha256"`
	Size              int64  `json:"size"`
	CommittedUnixNano int64  `json:"committed_unix_nano"`
}

// finalFile is one merged file the final manifest vouches for.
type finalFile struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}

// finalManifest is final.json, the commit point of an execution's result.
type finalManifest struct {
	Schema       string `json:"schema"`
	ExecutionID  string `json:"execution_id"`
	PlanDigest   string `json:"plan_digest"`
	ExitCode     int    `json:"exit_code"`
	Verdict      string `json:"verdict"`
	Invalid      bool   `json:"invalid"`
	Partial      bool   `json:"partial"`
	Slots        int    `json:"slots"`
	MissingSlots int    `json:"missing_slots"`
	Failovers    int    `json:"failovers"`
	// LostLoadShare is the fleet's lost_load_share when slots are missing
	// (see lossValidity); a pass or fail with missing slots is accepted
	// only when it is within the admission's max_lost_share.
	LostLoadShare     float64         `json:"lost_load_share,omitempty"`
	Receipts          []uploadReceipt `json:"receipts"`
	Files             []finalFile     `json:"files"`
	CommittedUnixNano int64           `json:"committed_unix_nano"`
}

// strictInput is what a strict Finish needs to publish final.json.
type strictInput struct {
	execDir    string
	execID     string
	planDigest string
	partial    bool
	receipts   []uploadReceipt
}

// execDir is the execution's directory; empty outside the strict
// profile.
func (m *Manager) execDir() string {
	if m.execID == "" {
		return ""
	}
	return filepath.Join(m.dir, m.execID)
}

// admit claims the execution directory and publishes its admission
// record. Any failure leaves the run unopened; a directory it created
// stays claimed, so the execution can only be collected (as a setup
// failure), never run again.
func (m *Manager) admit(plan *planv0.Plan, sum [32]byte, hard time.Duration) error {
	if err := execid.Check(m.execID); err != nil {
		return fmt.Errorf("controller: %w", err)
	}
	if m.dir == "" {
		return fmt.Errorf("controller: execution %s needs an evidence directory", m.execID)
	}
	if m.expected < 1 {
		return fmt.Errorf("controller: execution %s needs an expected worker count", m.execID)
	}
	if err := os.MkdirAll(m.dir, 0o755); err != nil {
		return fmt.Errorf("controller: evidence directory: %w", err)
	}
	dir := m.execDir()
	if err := os.Mkdir(dir, 0o755); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return fmt.Errorf("controller: execution %s was already admitted on this evidence volume; an execution never runs twice (collect it, or submit a new execution)", m.execID)
		}
		return fmt.Errorf("controller: claim execution %s: %w", m.execID, err)
	}
	if err := syncDir(m.dir); err != nil {
		return fmt.Errorf("controller: claim execution %s: %w", m.execID, err)
	}
	rec := admissionRecord{
		Schema:           admissionSchema,
		ExecutionID:      m.execID,
		PlanName:         plan.GetHeader().GetName(),
		PlanDigest:       hex.EncodeToString(sum[:]),
		DataDigest:       hex.EncodeToString(m.dataDigest),
		Image:            m.image,
		EngineVersion:    m.engineVersion,
		Slots:            m.expected,
		Owner:            m.owner,
		AdmittedUnixNano: m.now().UnixNano(),
		HardEndNano:      int64(hard),
		MaxLostShare:     m.maxLost,
	}
	raw, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return err
	}
	if err := publishFile(dir, admissionFile, raw); err != nil {
		return fmt.Errorf("controller: admission record for execution %s: %w", m.execID, err)
	}
	return nil
}

// writeStartIntent publishes start-intent.json for a validated run. The
// caller holds lifeMu, so the phase cannot move meanwhile except by Tick,
// which never leaves validated. An intent left by an earlier Start that
// failed afterwards is kept: that run was potentially started.
func (m *Manager) writeStartIntent(runID string) ([]startSlot, time.Time, error) {
	m.mu.Lock()
	err := m.gateLocked(runID)
	if err == nil && m.phase != PhaseValidated {
		err = transitionError(m.phase, PhaseRunning)
	}
	now := m.now()
	var roster []startSlot
	if err == nil {
		roster, err = m.preparedRosterLocked(now)
	}
	lead := m.lead
	m.unlock()
	if err != nil {
		return nil, time.Time{}, err
	}
	at := now.Add(lead)
	raw, err := json.MarshalIndent(startIntent{
		Schema: intentSchema, ExecutionID: m.execID, WrittenUnixNano: now.UnixNano(), PreparedRoster: roster,
		ScheduledStartUnixNano: at.UnixNano(),
	}, "", "  ")
	if err != nil {
		return nil, time.Time{}, err
	}
	if err := publishFile(m.execDir(), startIntentFile, raw); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return nil, time.Time{}, fmt.Errorf("controller: execution %s already has a start intent; collect it instead of starting it again", m.execID)
		}
		return nil, time.Time{}, fmt.Errorf("controller: start intent for execution %s: %w", m.execID, err)
	}
	return roster, at, nil
}

// checkStrictIdentityLocked holds a strict fleet to the controller's own
// build and the submitted data, not only to the first worker's.
func (m *Manager) checkStrictIdentityLocked(req *workerv0.RegisterRequest) error {
	if m.engineVersion != "" && req.GetEngineVersion() != m.engineVersion {
		return status.Error(codes.FailedPrecondition, fmt.Sprintf("engine version %q is not the controller's %q (a strict execution runs one pinned image)", req.GetEngineVersion(), m.engineVersion))
	}
	if !bytes.Equal(req.GetDataDigest(), m.dataDigest) {
		return status.Error(codes.FailedPrecondition, "data files differ from the submitted data (data digest mismatch)")
	}
	return nil
}

// uploadStrict stores a strict worker's bundle: the first accepted bundle
// of a slot is committed with a receipt and never replaced. An identical
// retry from the same worker gets the stored receipt back, in any phase,
// without writing or counting again.
func (m *Manager) uploadStrict(req *workerv0.UploadEvidenceRequest) (*workerv0.UploadEvidenceResponse, error) {
	body := req.GetBundleBytes()
	sum := sha256.Sum256(body)
	digest := hex.EncodeToString(sum[:])
	accepted := &workerv0.UploadEvidenceResponse{Accepted: true, StoredManifestDigest: sum[:]}
	m.mu.Lock()
	if m.runID == "" || (req.GetRunId() != "" && req.GetRunId() != m.runID) {
		m.unlock()
		return rejected("unknown run")
	}
	w := m.workers[req.GetWorkerId()]
	if w == nil || w.slot < 0 || w.slot >= len(m.slots) {
		m.unlock()
		return rejected("unknown worker")
	}
	slot := w.slot
	if rec := m.receipts[slot]; rec != nil {
		m.unlock()
		return retryAnswer(rec, req.GetWorkerId(), digest, accepted)
	}
	maxUp := m.maxUploadLocked()
	planDigest := m.digest
	reason := m.uploadRejectionLocked(req)
	m.unlock()
	if reason != "" {
		return rejected(reason)
	}
	if n := len(body); n > maxUp {
		return nil, status.Errorf(codes.ResourceExhausted, "controller: evidence bundle is %d bytes, over the %d byte upload limit", n, maxUp)
	}
	if _, ok := req.GetPayload().(*workerv0.UploadEvidenceRequest_BundleBytes); !ok {
		if _, uri := req.GetPayload().(*workerv0.UploadEvidenceRequest_BundleUri); uri {
			return rejected("uri payload rejected")
		}
		return rejected("missing bundle bytes")
	}
	ev, err := inspectBundleLimits(body, m.bundleLimits)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "controller: evidence: %v", err)
	}
	if err := checkStrictBundle(body, planDigest, m.execID); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "controller: evidence: %v", err)
	}
	// commitMu orders commits with Finish: beginFinish takes it, so a
	// commit either lands before the merge copies the uploads or sees
	// the run finalizing. Heartbeats never wait on it.
	m.commitMu.Lock()
	defer m.commitMu.Unlock()
	m.mu.Lock()
	if rec := m.receipts[slot]; rec != nil {
		m.unlock()
		return retryAnswer(rec, req.GetWorkerId(), digest, accepted)
	}
	if reason := m.uploadRejectionLocked(req); reason != "" {
		m.unlock()
		return rejected(reason)
	}
	if w.slot != slot || m.slots[slot].holder != w.id {
		m.unlock()
		return rejected("worker no longer holds its slot")
	}
	rec := &uploadReceipt{
		Schema:            receiptSchema,
		ExecutionID:       m.execID,
		Slot:              slot,
		WorkerID:          w.id,
		Fence:             req.GetFencingToken(),
		SHA256:            digest,
		Size:              int64(len(body)),
		CommittedUnixNano: m.now().UnixNano(),
	}
	m.slots[slot].committing = true
	m.unlock()
	if err := m.commitBundle(rec, body); err != nil {
		m.mu.Lock()
		m.slots[slot].committing = false
		m.unlock()
		if errors.Is(err, errSlotConflict) {
			return rejected(err.Error())
		}
		return nil, status.Errorf(codes.Internal, "controller: store evidence: %v", err)
	}
	// The receipt is on disk: the slot's evidence is this bundle, whatever
	// happened to the lease while it was written.
	m.mu.Lock()
	defer m.unlock()
	if m.receipts == nil {
		m.receipts = make(map[int]*uploadReceipt)
	}
	m.receipts[slot] = rec
	ev.bundle = filepath.Join(m.execDir(), "workers", slotName(slot)+bundleSuffix)
	m.bundles[w.id] = ev
	m.slots[slot].uploaded = true
	m.slots[slot].committing = false
	return accepted, nil
}

// retryAnswer answers an upload for a slot that already has a receipt.
func retryAnswer(rec *uploadReceipt, worker, digest string, accepted *workerv0.UploadEvidenceResponse) (*workerv0.UploadEvidenceResponse, error) {
	if rec.WorkerID == worker && rec.SHA256 == digest {
		return accepted, nil
	}
	return rejected(errSlotConflict.Error())
}

// commitBundle publishes a slot's bundle and then its receipt, each
// create-once. A bundle already published by an attempt whose receipt was
// never written is completed only by the same bytes.
func (m *Manager) commitBundle(rec *uploadReceipt, body []byte) error {
	dir := filepath.Join(m.execDir(), "workers")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	base := slotName(rec.Slot)
	if err := publishFile(dir, base+bundleSuffix, body); err != nil {
		if !errors.Is(err, fs.ErrExist) {
			return err
		}
		have, rerr := fileSHA256(filepath.Join(dir, base+bundleSuffix))
		if rerr != nil {
			return rerr
		}
		if have != rec.SHA256 {
			return errSlotConflict
		}
	}
	raw, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return err
	}
	if err := publishFile(dir, base+receiptSuffix, raw); err != nil {
		if !errors.Is(err, fs.ErrExist) {
			return err
		}
		var have uploadReceipt
		b, rerr := os.ReadFile(filepath.Join(dir, base+receiptSuffix))
		if rerr != nil {
			return rerr
		}
		if json.Unmarshal(b, &have) != nil || have.SHA256 != rec.SHA256 || have.WorkerID != rec.WorkerID {
			return errSlotConflict
		}
	}
	return nil
}

// checkStrictBundle requires a bundle to carry the admitted plan and to
// name this execution in run.json.
func checkStrictBundle(body, planDigest []byte, execID string) error {
	zr, err := zip.NewReader(bytes.NewReader(body), int64(len(body)))
	if err != nil {
		return fmt.Errorf("zip: %w", err)
	}
	var sawPlan, sawRun bool
	for _, f := range zr.File {
		switch f.Name {
		case "plan.pb":
			buf, err := readZipEntry(f)
			if err != nil {
				return err
			}
			var p planv0.Plan
			if err := proto.Unmarshal(buf, &p); err != nil {
				return fmt.Errorf("plan.pb: %w", err)
			}
			sum, err := canonical.Digest(&p)
			if err != nil {
				return fmt.Errorf("plan.pb: %w", err)
			}
			if !bytes.Equal(sum[:], planDigest) {
				return errors.New("plan.pb is not the admitted plan")
			}
			sawPlan = true
		case "run.json":
			buf, err := readZipEntry(f)
			if err != nil {
				return err
			}
			var info struct {
				RunID string `json:"run_id"`
			}
			if err := json.Unmarshal(buf, &info); err != nil {
				return fmt.Errorf("run.json: %w", err)
			}
			if info.RunID != execID {
				return fmt.Errorf("run.json names run %q, not execution %s", info.RunID, execID)
			}
			sawRun = true
		}
	}
	if !sawPlan {
		return errors.New("bundle has no plan.pb")
	}
	if !sawRun {
		return errors.New("bundle has no run.json")
	}
	return nil
}

// strictInputLocked is the strict part of a Finish, or nil.
func (m *Manager) strictInputLocked(partial bool) *strictInput {
	if m.execID == "" {
		return nil
	}
	in := &strictInput{
		execDir:    m.execDir(),
		execID:     m.execID,
		planDigest: hex.EncodeToString(m.digest),
		partial:    partial,
	}
	for _, rec := range m.receipts {
		in.receipts = append(in.receipts, *rec)
	}
	slices.SortFunc(in.receipts, func(a, b uploadReceipt) int { return a.Slot - b.Slot })
	return in
}

// commitFinal makes the merged files durable, checksums them and
// publishes final.json, the execution's commit point.
func commitFinal(in *finishInput, run *mergedRun, now time.Time) error {
	s := in.strict
	files, err := syncTree(in.dir, s.execDir)
	if err != nil {
		return fmt.Errorf("controller: commit merged evidence: %w", err)
	}
	man := finalManifest{
		Schema:            finalSchema,
		ExecutionID:       s.execID,
		PlanDigest:        s.planDigest,
		ExitCode:          run.report.ExitCode,
		Verdict:           runsummary.VerdictWord(run.report.ExitCode),
		Invalid:           run.report.Invalid,
		Partial:           s.partial,
		Slots:             in.slots,
		MissingSlots:      in.missing,
		Failovers:         in.failovers,
		Receipts:          s.receipts,
		Files:             files,
		CommittedUnixNano: now.UnixNano(),
	}
	if run.loss != nil {
		man.LostLoadShare = run.loss.Share
	}
	if man.Receipts == nil {
		man.Receipts = []uploadReceipt{}
	}
	raw, err := json.MarshalIndent(man, "", "  ")
	if err != nil {
		return err
	}
	if err := publishFile(s.execDir, finalManifestFile, raw); err != nil {
		return fmt.Errorf("controller: publish final manifest: %w", err)
	}
	return nil
}

// syncTree fsyncs every file and directory under dir and returns each
// file's checksum, with paths relative to root in slash form.
func syncTree(dir, root string) ([]finalFile, error) {
	var out []finalFile
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return syncDir(p)
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("%s is not a regular file", p)
		}
		f, err := os.Open(p)
		if err != nil {
			return err
		}
		defer f.Close()
		if err := f.Sync(); err != nil {
			return err
		}
		h := sha256.New()
		n, err := io.Copy(h, f)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		out = append(out, finalFile{Path: filepath.ToSlash(rel), SHA256: hex.EncodeToString(h.Sum(nil)), Size: n})
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := syncDir(root); err != nil {
		return nil, err
	}
	slices.SortFunc(out, func(a, b finalFile) int { return strings.Compare(a.Path, b.Path) })
	return out, nil
}

// publishFile writes body to dir/name once: a synced staging file is
// linked into place, which fails with fs.ErrExist when the name is taken,
// and the directory is synced so the name survives a crash.
func publishFile(dir, name string, body []byte) error {
	tmp, err := os.CreateTemp(dir, stagePrefix+"*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(body); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o644); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := linkFile(tmp.Name(), filepath.Join(dir, name)); err != nil {
		return err
	}
	return syncDir(dir)
}

// syncDir makes a directory's entries durable. Windows cannot sync a
// directory; there the entries are as durable as the filesystem makes them.
func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
