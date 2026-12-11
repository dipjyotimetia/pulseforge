package cli_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dipjyotimetia/pulseforge/internal/cli"
)

func TestInitValidatePlanAndLock(t *testing.T) {
	dir := t.TempDir()
	if code := cli.Execute([]string{"init", dir}); code != 0 {
		t.Fatalf("init %d", code)
	}
	if code := cli.Execute([]string{"validate", filepath.Join(dir, "scenario.yaml")}); code != 0 {
		t.Fatalf("validate %d", code)
	}
	if code := cli.Execute([]string{"plan", filepath.Join(dir, "scenario.yaml")}); code != 0 {
		t.Fatalf("plan %d", code)
	}
	bin := filepath.Join(dir, "note.txt")
	if err := os.WriteFile(bin, []byte("adapter-bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	lock := filepath.Join(dir, "adapters.lock")
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(wd) })
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	if code := cli.Execute([]string{"adapters", "add", "echo", bin}); code != 0 {
		t.Fatalf("add %d", code)
	}
	if code := cli.Execute([]string{"adapters", "verify", "echo", bin}); code != 0 {
		t.Fatalf("verify %d", code)
	}
	if code := cli.Execute([]string{"adapters", "list"}); code != 0 {
		t.Fatalf("list %d", code)
	}
	if _, err := os.Stat(lock); err != nil {
		t.Fatal(err)
	}
}

func TestMissingFileIsToolError(t *testing.T) {
	if code := cli.Execute([]string{"validate", filepath.Join(t.TempDir(), "missing.yaml")}); code != 3 {
		t.Fatalf("code %d", code)
	}
}

func TestDebugPrintsSourceLine(t *testing.T) {
	dir := t.TempDir()
	scenario := filepath.Join(dir, "bad.yaml")
	const src = "name: bad\nseed: 1\nhardEnd: 2s\nscenarios:\n  - name: check\n    workload: closed:1\n    overload: Drop\n    slots: 1\n    steps:\n      - assert: \"slots[0] != ''\"\n      - end: true\n"
	if err := os.WriteFile(scenario, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	// Capture stdout by running the package main in a subprocess so the
	// printed trace is observable. cli.Execute writes to os.Stdout.
	cmd := exec.Command("go", "run", "./cmd/pulseforge", "debug", scenario, "--out", filepath.Join(dir, "evidence"), "--max-arrivals", "1")
	cmd.Dir = moduleRoot(t)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected non-zero exit, output:\n%s", out)
	}
	text := string(out)
	if !strings.Contains(text, "bad.yaml:") || !strings.Contains(text, "assert") {
		t.Fatalf("output missing source line:\n%s", text)
	}
}

func moduleRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.mod not found")
		}
		dir = parent
	}
}
