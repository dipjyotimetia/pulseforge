package controller

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Opening a run clears the merged/ and workers/ evidence an earlier run of
// the same id left behind, so the new merged summary never mixes in old
// histograms. Anything else under the run's directory is left alone.
func TestOpenClearsStaleRunEvidence(t *testing.T) {
	dir := t.TempDir()
	stale := []string{
		filepath.Join(dir, "demo", "merged", "histograms", "ping.old.latency_nano.pb"),
		filepath.Join(dir, "demo", "workers", "old-pod", "bundle.bin"),
	}
	keep := filepath.Join(dir, "demo", "notes.txt")
	other := filepath.Join(dir, "other", "merged", "summary.json")
	for _, p := range append(stale, keep, other) {
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	m := New(Options{Secret: testSecret, Dir: dir, ExpectedWorkers: 1})
	if err := m.Open(operator(), testPlan("demo", int64(time.Minute), 1)); err != nil {
		t.Fatal(err)
	}
	for _, sub := range []string{"merged", "workers"} {
		if _, err := os.Stat(filepath.Join(dir, "demo", sub)); !os.IsNotExist(err) {
			t.Errorf("%s/ of the earlier run survived Open: %v", sub, err)
		}
	}
	for _, p := range []string{keep, other} {
		if _, err := os.Stat(p); err != nil {
			t.Errorf("Open removed %s, which is not the run's merged/ or workers/: %v", p, err)
		}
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
