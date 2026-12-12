package controller

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// ExecutionResult is what a strict execution's evidence supports.
type ExecutionResult struct {
	// ExitCode follows the run's codes: 0 pass and 1 objective fail only
	// from a verified final commit with complete coverage; 2 invalid,
	// which is also what an execution that may have sent load gets
	// without a verified commit; 3 a proven pre-start setup failure.
	ExitCode    int    `json:"exit_code"`
	ExecutionID string `json:"execution_id,omitempty"`
	// Verdict is pass, fail, invalid or error, after ExitCode.
	Verdict string `json:"verdict"`
	// Reason says why, in one line.
	Reason string `json:"reason"`
	// Committed is true when final.json was verified.
	Committed bool `json:"committed"`
}

// CollectionError means the execution directory could not be read: the
// evidence may still be there. It is never a verdict, and never a reason
// to run the execution again or to delete its volume.
type CollectionError struct{ Err error }

func (e *CollectionError) Error() string { return "collect: " + e.Err.Error() }
func (e *CollectionError) Unwrap() error { return e.Err }

// VerifyExecution reads a strict execution directory, the controller's
// or an exported copy, and checks it in this order:
//
//   - no admission record: the claim was taken but nothing was admitted,
//     a proven setup failure (3);
//   - no start intent: no worker was ever told to start (3);
//   - a start intent but no final manifest: the execution may have sent
//     load and has no committed result (2);
//   - a final manifest whose merged files, receipts or bundles do not
//     match, or whose coverage is incomplete for a pass or fail (2);
//   - otherwise the committed exit code (0, 1 or 2).
//
// A record that exists but cannot be parsed is corrupt evidence (2). A
// directory or file that cannot be read for any other reason than not
// existing returns a *CollectionError instead of a result.
func VerifyExecution(dir string) (ExecutionResult, error) {
	fi, err := os.Stat(dir)
	if err != nil {
		return ExecutionResult{}, &CollectionError{err}
	}
	if !fi.IsDir() {
		return ExecutionResult{}, &CollectionError{fmt.Errorf("%s is not a directory", dir)}
	}
	var adm admissionRecord
	switch ok, err := readRecord(filepath.Join(dir, admissionFile), &adm); {
	case err != nil:
		return ExecutionResult{}, err
	case !ok:
		return result(3, "", "the execution was claimed but never admitted (setup failed before start)", false), nil
	}
	if adm.Schema != admissionSchema || adm.ExecutionID == "" {
		return result(2, adm.ExecutionID, "admission.json is not a known admission record", false), nil
	}
	id := adm.ExecutionID
	var intent startIntent
	hasIntent, err := readRecord(filepath.Join(dir, startIntentFile), &intent)
	if err != nil {
		return ExecutionResult{}, err
	}
	var man finalManifest
	hasFinal, err := readRecord(filepath.Join(dir, finalManifestFile), &man)
	if err != nil {
		return ExecutionResult{}, err
	}
	switch {
	case !hasIntent && hasFinal:
		return result(2, id, "final.json exists without a start intent", false), nil
	case !hasIntent:
		return result(3, id, "no start intent: no worker was told to start (setup failed before start)", false), nil
	case intent.Schema != intentSchema || intent.ExecutionID != id:
		return result(2, id, "start-intent.json does not belong to this execution", false), nil
	case !hasFinal:
		return result(2, id, "the execution may have sent load but has no committed result", false), nil
	}
	if reason, err := checkFinal(dir, &adm, &man); err != nil {
		return ExecutionResult{}, err
	} else if reason != "" {
		return result(2, id, reason, false), nil
	}
	return result(man.ExitCode, id, "verified committed result", true), nil
}

func result(code int, id, reason string, committed bool) ExecutionResult {
	verdict := map[int]string{0: "pass", 1: "fail", 2: "invalid", 3: "error"}[code]
	return ExecutionResult{ExitCode: code, ExecutionID: id, Verdict: verdict, Reason: reason, Committed: committed}
}

// readRecord reads a JSON record. ok is false when the file does not
// exist; a file that exists but does not parse is returned as a zero
// value with ok true, so the caller's schema check calls it corrupt.
func readRecord(path string, v any) (bool, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, &CollectionError{err}
	}
	_ = json.Unmarshal(b, v)
	return true, nil
}

// checkFinal checks final.json against the admission record and the files
// it names. It returns why the result cannot be trusted, or "".
func checkFinal(dir string, adm *admissionRecord, man *finalManifest) (string, error) {
	switch {
	case man.Schema != finalSchema:
		return "final.json is not a known final manifest", nil
	case man.ExecutionID != adm.ExecutionID:
		return fmt.Sprintf("final.json names execution %q", man.ExecutionID), nil
	case man.PlanDigest != adm.PlanDigest:
		return "final.json names another plan than the admitted one", nil
	case man.ExitCode < 0 || man.ExitCode > 2:
		return fmt.Sprintf("final.json has exit code %d", man.ExitCode), nil
	case man.Slots != adm.Slots:
		return fmt.Sprintf("final.json covers %d slots, the admission %d", man.Slots, adm.Slots), nil
	case len(man.Receipts)+man.MissingSlots != man.Slots:
		return fmt.Sprintf("final.json lists %d receipts and %d missing slots for %d slots", len(man.Receipts), man.MissingSlots, man.Slots), nil
	}
	if man.ExitCode < 2 && (man.Invalid || man.Partial || man.MissingSlots > 0 || len(man.Receipts) != man.Slots) {
		return "final.json claims a pass or fail without complete coverage", nil
	}
	seen := map[int]bool{}
	for _, rec := range man.Receipts {
		if rec.Slot < 0 || rec.Slot >= man.Slots || seen[rec.Slot] {
			return fmt.Sprintf("final.json lists slot %d twice or out of range", rec.Slot), nil
		}
		seen[rec.Slot] = true
		var disk uploadReceipt
		path := filepath.Join(dir, "workers", slotName(rec.Slot)+receiptSuffix)
		ok, err := readRecord(path, &disk)
		if err != nil {
			return "", err
		}
		if !ok || disk != rec || disk.ExecutionID != adm.ExecutionID {
			return fmt.Sprintf("receipt of slot %d is missing or differs from final.json", rec.Slot), nil
		}
		if reason, err := checkFile(dir, "workers/"+slotName(rec.Slot)+bundleSuffix, rec.SHA256, rec.Size); err != nil || reason != "" {
			return reason, err
		}
	}
	if len(man.Files) == 0 {
		return "final.json lists no merged files", nil
	}
	for _, f := range man.Files {
		if !strings.HasPrefix(f.Path, "merged/") || !filepath.IsLocal(filepath.FromSlash(f.Path)) {
			return fmt.Sprintf("final.json lists %q outside merged/", f.Path), nil
		}
		if reason, err := checkFile(dir, f.Path, f.SHA256, f.Size); err != nil || reason != "" {
			return reason, err
		}
	}
	return "", nil
}

// checkFile compares one file's size and sha256 with what was committed.
func checkFile(dir, rel, sha string, size int64) (string, error) {
	path := filepath.Join(dir, filepath.FromSlash(rel))
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return rel + " is missing", nil
	}
	if err != nil {
		return "", &CollectionError{err}
	}
	sum := sha256.Sum256(b)
	if int64(len(b)) != size || hex.EncodeToString(sum[:]) != sha {
		return rel + " does not match its committed checksum", nil
	}
	return "", nil
}
