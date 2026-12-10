package cli_test

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dipjyotimetia/pulseforge/cli"
)

func TestProvisionAndImport(t *testing.T) {
	dir := t.TempDir()
	if code := cli.Execute([]string{"init", dir}); code != 0 {
		t.Fatalf("init %d", code)
	}
	scenario := filepath.Join(dir, "scenario.yaml")
	// Execute writes provision YAML to the process stdout. Capture it.
	old := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	code := cli.Execute([]string{"provision", "--image", "pulseforge:dev", "--workers", "2", scenario})
	_ = w.Close()
	os.Stdout = old
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(r)
	if code != 0 {
		t.Fatalf("provision %d\n%s", code, buf.String())
	}
	if !strings.Contains(buf.String(), "pulseforge-worker") || !strings.Contains(buf.String(), "pulseforge:dev") {
		t.Fatalf("manifest missing worker image:\n%s", buf.String())
	}

	targets := filepath.Join(dir, "targets.txt")
	if err := os.WriteFile(targets, []byte("GET http://127.0.0.1:8080/health\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	r, w, err = os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	code = cli.Execute([]string{"import", "vegeta", targets})
	_ = w.Close()
	os.Stdout = old
	buf.Reset()
	_, _ = buf.ReadFrom(r)
	if code != 0 {
		t.Fatalf("import %d\n%s", code, buf.String())
	}
	if !strings.Contains(buf.String(), "kind: get") || !strings.Contains(buf.String(), "http://127.0.0.1:8080/health") {
		t.Fatalf("import yaml:\n%s", buf.String())
	}

	if code := cli.Execute([]string{"history", "list", dir}); code != 0 {
		t.Fatalf("history %d", code)
	}
}

func TestControllerPhase(t *testing.T) {
	dir := t.TempDir()
	if code := cli.Execute([]string{"init", dir}); code != 0 {
		t.Fatalf("init %d", code)
	}
	scenario := filepath.Join(dir, "scenario.yaml")
	oldIn := os.Stdin
	oldOut := os.Stdout
	inR, inW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdin = inR
	outR, outW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = outW
	if _, err := inW.WriteString("phase\n"); err != nil {
		t.Fatal(err)
	}
	_ = inW.Close()
	code := cli.Execute([]string{"controller", "--listen", "127.0.0.1:0", "--secret", "test-secret", scenario})
	_ = outW.Close()
	os.Stdin = oldIn
	os.Stdout = oldOut
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(outR)
	if code != 0 {
		t.Fatalf("controller %d\n%s", code, buf.String())
	}
	if !strings.Contains(buf.String(), "validated") {
		t.Fatalf("stdout:\n%s", buf.String())
	}
}
