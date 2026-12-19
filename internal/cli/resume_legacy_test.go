package cli

import (
	"bytes"
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

// --resume on a legacy (non-strict) run is refused with the reason: a
// legacy run has no fencing journal, so resuming it could let an old
// holder and a replacement send the same share of the load (ADR-026).
func TestControllerResumeRefusesLegacyRun(t *testing.T) {
	dir := t.TempDir()
	if code := Execute([]string{"init", dir}); code != 0 {
		t.Fatalf("init %d", code)
	}
	root := newRoot()
	var errOut bytes.Buffer
	root.SetOut(&bytes.Buffer{})
	root.SetErr(&errOut)
	root.SetArgs([]string{"controller", "--auto", "--resume", "--listen", "127.0.0.1:0",
		"--secret", strings.Repeat("s", 32), "--evidence-dir", t.TempDir(), filepath.Join(dir, "scenario.yaml")})
	err := root.Execute()
	exit, ok := errors.AsType[*ExitError](err)
	if !ok || exit.ExitCode() != 3 || !strings.Contains(err.Error(), "fencing tokens") {
		t.Fatalf("legacy --resume: %v", err)
	}
}
