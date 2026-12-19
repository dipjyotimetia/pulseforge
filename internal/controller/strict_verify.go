package controller

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"

	runsummary "github.com/dipjyotimetia/typhon/internal/engine/summary"
	"github.com/dipjyotimetia/typhon/internal/execid"
)

// ExecutionResult classifies the evidence available for one execution.
type ExecutionResult struct {
	ExitCode    int    `json:"exit_code"`
	ExecutionID string `json:"execution_id,omitempty"`
	Verdict     string `json:"verdict"`
	Reason      string `json:"reason"`
	Committed   bool   `json:"committed"`
}

// CollectionError means an I/O error prevented verification. It is not a verdict.
type CollectionError struct{ Err error }

func (e *CollectionError) Error() string { return "collect: " + e.Err.Error() }
func (e *CollectionError) Unwrap() error { return e.Err }

// invalidEvidence means the copy was readable but cannot prove a verdict.
type invalidEvidence struct{ reason string }

func (e *invalidEvidence) Error() string { return e.reason }

func invalidf(format string, args ...any) error {
	return &invalidEvidence{fmt.Sprintf(format, args...)}
}

// VerifyExecution accepts a verified final commit, rejects broken or
// contradictory records as invalid, and calls a run a setup failure only
// when nothing on disk indicates that it reached execution.
func VerifyExecution(dir string) (ExecutionResult, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return ExecutionResult{}, &CollectionError{err}
	}
	defer root.Close()
	res, err := verifyExecution(root)
	if err == nil {
		return res, nil
	}
	if invalid, ok := errors.AsType[*invalidEvidence](err); ok {
		return result(2, res.ExecutionID, invalid.reason, false), nil
	}
	return ExecutionResult{}, &CollectionError{err}
}

func verifyExecution(root *os.Root) (ExecutionResult, error) {
	var adm admissionRecord
	admitted, err := readRecord(root, admissionFile, &adm)
	if err != nil {
		return ExecutionResult{}, err
	}
	id := adm.ExecutionID
	identity := ExecutionResult{ExecutionID: id}
	if admitted && (adm.Schema != admissionSchema || execid.Check(id) != nil || adm.Slots < 1 || !validDigest(adm.PlanDigest)) {
		return identity, invalidf("admission.json is not a known admission record")
	}
	var intent startIntent
	started, err := readRecord(root, startIntentFile, &intent)
	if err != nil {
		return identity, err
	}
	var man finalManifest
	finished, err := readRecord(root, finalManifestFile, &man)
	if err != nil {
		return identity, err
	}
	if !admitted || !started {
		output := started || finished
		for _, name := range []string{"workers", "merged"} {
			if _, err := root.Lstat(name); err == nil {
				output = true
			} else if !errors.Is(err, fs.ErrNotExist) {
				return identity, err
			}
		}
		if output {
			return identity, invalidf("execution evidence exists without both admission and start records")
		}
		return result(3, id, "no evidence of start (setup failed)", false), nil
	}
	if intent.Schema != intentSchema || intent.ExecutionID != id {
		return identity, invalidf("start-intent.json does not belong to this execution")
	}
	if !finished {
		return identity, invalidf("the execution may have sent load but has no committed result")
	}
	if err := checkFinal(root, &adm, &intent, &man); err != nil {
		return identity, err
	}
	return result(man.ExitCode, id, "verified committed result", true), nil
}

func result(code int, id, reason string, committed bool) ExecutionResult {
	return ExecutionResult{ExitCode: code, ExecutionID: id, Verdict: strings.ToLower(runsummary.VerdictWord(code)), Reason: reason, Committed: committed}
}

const maxControlRecord = 32 << 20

func readRecord(root *os.Root, name string, v any) (bool, error) {
	file, err := openEvidenceFile(root, name)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer file.Close()
	b, err := io.ReadAll(io.LimitReader(file, maxControlRecord+1))
	if err != nil {
		return false, err
	}
	if len(b) > maxControlRecord || json.Unmarshal(b, v) != nil {
		return false, invalidf("%s is malformed or exceeds the record limit", name)
	}
	return true, nil
}

// openEvidenceFile confines reads to the evidence root and refuses special
// files instead of blocking on them or following a leaf symlink.
func openEvidenceFile(root *os.Root, name string) (*os.File, error) {
	st, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() {
		return nil, invalidf("%s is not a regular evidence file", name)
	}
	return root.Open(name)
}

func validDigest(s string) bool {
	decoded, err := hex.DecodeString(s)
	return err == nil && len(decoded) == sha256.Size && s == strings.ToLower(s)
}

func checkFinal(root *os.Root, adm *admissionRecord, intent *startIntent, man *finalManifest) error {
	switch {
	case man.Schema != finalSchema || man.ExecutionID != adm.ExecutionID || man.PlanDigest != adm.PlanDigest:
		return invalidf("final.json does not match the admission")
	case man.ExitCode < 0 || man.ExitCode > 2 || man.Verdict != runsummary.VerdictWord(man.ExitCode) || man.Invalid != (man.ExitCode == 2):
		return invalidf("final.json has inconsistent verdict fields")
	case man.Slots != adm.Slots || man.MissingSlots < 0 || man.MissingSlots > man.Slots || len(man.Receipts) != man.Slots-man.MissingSlots:
		return invalidf("final.json has inconsistent slot coverage")
	case man.ExitCode < 2 && man.Failovers != 0:
		return invalidf("final.json claims a pass or fail without complete coverage")
	case man.ExitCode < 2 && (man.Partial || man.MissingSlots > 0) &&
		(adm.MaxLostShare <= 0 || man.MissingSlots == 0 || !(man.LostLoadShare > 0 && man.LostLoadShare <= adm.MaxLostShare)):
		// A lost worker is tolerated only within the tolerance admitted
		// before the start, and only with its lost share stated.
		return invalidf("final.json claims a pass or fail without complete coverage")
	}
	// Older v1 evidence did not store a prepared roster. New evidence
	// binds receipts to exactly the workers and fences that could start.
	roster := intent.PreparedRoster
	if roster != nil {
		if len(roster) != adm.Slots {
			return invalidf("start intent does not have a complete prepared roster")
		}
		seen := map[string]bool{}
		for i, slot := range roster {
			if slot.Slot != i || slot.WorkerID == "" || slot.Fence == 0 || seen[slot.WorkerID] {
				return invalidf("start intent has an invalid prepared roster")
			}
			seen[slot.WorkerID] = true
		}
	}
	slots, workers := map[int]bool{}, map[string]bool{}
	for _, rec := range man.Receipts {
		if rec.Slot < 0 || rec.Slot >= man.Slots || slots[rec.Slot] || rec.Schema != receiptSchema ||
			rec.ExecutionID != adm.ExecutionID || rec.WorkerID == "" || workers[rec.WorkerID] || rec.Fence == 0 {
			return invalidf("final.json contains an invalid or duplicate slot receipt")
		}
		if roster != nil && roster[rec.Slot] != (startSlot{Slot: rec.Slot, WorkerID: rec.WorkerID, Fence: rec.Fence}) {
			return invalidf("receipt of slot %d disagrees with the prepared roster", rec.Slot)
		}
		slots[rec.Slot], workers[rec.WorkerID] = true, true
		var disk uploadReceipt
		ok, err := readRecord(root, filepath.Join("workers", slotName(rec.Slot)+receiptSuffix), &disk)
		if err != nil {
			return err
		}
		if !ok || disk != rec {
			return invalidf("receipt of slot %d is missing or differs from final.json", rec.Slot)
		}
		if err := checkFile(root, "workers/"+slotName(rec.Slot)+bundleSuffix, rec.SHA256, rec.Size); err != nil {
			return err
		}
	}
	files := map[string]bool{}
	for _, f := range man.Files {
		if !strings.HasPrefix(f.Path, "merged/") || path.Clean(f.Path) != f.Path ||
			strings.Contains(f.Path, "\\") || !filepath.IsLocal(filepath.FromSlash(f.Path)) || files[f.Path] {
			return invalidf("final.json has a noncanonical or duplicate merged file path")
		}
		files[f.Path] = true
		if err := checkFile(root, f.Path, f.SHA256, f.Size); err != nil {
			return err
		}
	}
	for _, required := range []string{"summary.json", "run.json", "fleet.json", "counters.json", "counters.pb", "validity.json", "objectives.json"} {
		if !files["merged/"+required] {
			return invalidf("final.json omits merged/%s", required)
		}
	}
	var summary struct {
		SchemaVersion string `json:"schema_version"`
		Run           string `json:"run"`
		Verdict       string `json:"verdict"`
		ExitCode      *int   `json:"exit_code"`
	}
	ok, err := readRecord(root, filepath.Join("merged", "summary.json"), &summary)
	if err != nil {
		return err
	}
	if !ok || summary.SchemaVersion != runsummary.SchemaVersion || summary.Run != adm.ExecutionID ||
		summary.ExitCode == nil || *summary.ExitCode != man.ExitCode || summary.Verdict != man.Verdict {
		return invalidf("final.json disagrees with the merged summary")
	}
	return nil
}

func checkFile(root *os.Root, rel, sha string, size int64) error {
	if size < 0 || !validDigest(sha) {
		return invalidf("%s has an invalid checksum or size record", rel)
	}
	f, err := openEvidenceFile(root, filepath.FromSlash(rel))
	if errors.Is(err, fs.ErrNotExist) {
		return invalidf("%s is missing", rel)
	}
	if err != nil {
		return err
	}
	defer f.Close()
	if fi, err := f.Stat(); err != nil {
		return err
	} else if fi.Size() != size {
		return invalidf("%s does not match its committed size", rel)
	}
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return err
	}
	if n != size || hex.EncodeToString(h.Sum(nil)) != sha {
		return invalidf("%s does not match its committed checksum", rel)
	}
	return nil
}
