package controller

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Two runs of the same plan keep separate evidence: each gets its own
// evidence id (plan name, UTC time, random suffix) and directory, and an
// earlier run's directory is never touched. The run id on the wire stays
// the plan name.
func TestRunsOfOnePlanKeepSeparateEvidence(t *testing.T) {
	dir := t.TempDir()
	old := filepath.Join(dir, "demo", "merged", "summary.json")
	if err := os.MkdirAll(filepath.Dir(old), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(old, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for range 3 {
		m := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 1})
		if err := m.Open(operator(), testPlan("demo", int64(time.Minute), 1)); err != nil {
			t.Fatal(err)
		}
		id := m.EvidenceID()
		if !strings.HasPrefix(id, "demo-") || seen[id] {
			t.Fatalf("evidence id %q (seen %v)", id, seen)
		}
		seen[id] = true
		if want := filepath.Join(dir, id, "merged"); m.MergedDir() != want {
			t.Fatalf("merged dir %s, want %s", m.MergedDir(), want)
		}
		if ph := phaseOf(t, m, "demo"); ph != PhaseValidated {
			t.Fatalf("run id on the wire is not the plan name: phase %s", ph)
		}
		if err := os.MkdirAll(m.MergedDir(), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := os.Stat(old); err != nil {
		t.Fatalf("an earlier run's evidence was removed: %v", err)
	}
	// An explicit evidence id that exists is refused, never overwritten.
	m := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 1, EvidenceID: "demo"})
	if err := m.Open(operator(), testPlan("demo", int64(time.Minute), 1)); err == nil {
		t.Fatal("opened over an existing evidence directory")
	}
}

// The run id (the plan name) is joined under the evidence root, so a name
// that is not a single safe path element is refused before anything is
// written or removed.
func TestOpenRefusesUnsafeRunID(t *testing.T) {
	for _, name := range []string{".", "..", "../escaped", "a/b", `a\b`, "/abs", "tab\there", "nul\x00"} {
		root := t.TempDir()
		dir := filepath.Join(root, "ev")
		victim := filepath.Join(root, "escaped", "merged", "keep")
		if err := os.MkdirAll(victim, 0o755); err != nil {
			t.Fatal(err)
		}
		m := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 1})
		if err := m.Open(operator(), testPlan(name, int64(time.Minute), 1)); err == nil {
			t.Errorf("run id %q accepted", name)
			continue
		}
		if ph := phaseOf(t, m, ""); ph != PhaseCreated {
			t.Errorf("run id %q: phase %s after a refused Open", name, ph)
		}
		if _, err := os.Stat(victim); err != nil {
			t.Errorf("run id %q: Open touched %s outside the evidence dir: %v", name, victim, err)
		}
	}
	m := New(Options{Secret: testSecret, Dir: t.TempDir(), ExpectedWorkers: 1})
	if err := m.Open(operator(), testPlan("my-plan_v2.1 load", int64(time.Minute), 1)); err != nil {
		t.Fatalf("ordinary plan name refused: %v", err)
	}
}
