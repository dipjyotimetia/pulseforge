package cli

import (
	"os"
	"path/filepath"
	"testing"
)

// A project from before the rename keeps its .pulseforge/allow until it has
// a .typhon/allow, which then wins.
func TestAllowFilePathFallsBackToLegacyDir(t *testing.T) {
	base := t.TempDir()
	current := filepath.Join(base, ".typhon", "allow")
	legacy := filepath.Join(base, ".pulseforge", "allow")
	if got := allowFilePath(base); got != current {
		t.Fatalf("no file: %s, want %s", got, current)
	}
	if err := os.MkdirAll(filepath.Dir(legacy), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(legacy, []byte("old.example\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := allowFilePath(base); got != legacy {
		t.Fatalf("legacy only: %s, want %s", got, legacy)
	}
	if hosts := readAllowFile(allowFilePath(base)); len(hosts) != 1 || hosts[0] != "old.example" {
		t.Fatalf("legacy hosts: %v", hosts)
	}
	if err := os.MkdirAll(filepath.Dir(current), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(current, []byte("new.example\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := allowFilePath(base); got != current {
		t.Fatalf("both: %s, want %s", got, current)
	}
}
