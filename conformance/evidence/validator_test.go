package evidence_test

import (
	"os"
	"path/filepath"
	"testing"

	ce "github.com/dipjyotimetia/pulseforge/conformance/evidence"
	evidencev0 "github.com/dipjyotimetia/pulseforge/contracts/evidence/v0"
	"google.golang.org/protobuf/proto"
)

func TestSampleBundleValid(t *testing.T) {
	dir := filepath.Join("sample_bundle")
	if err := ce.ValidateBundleDir(dir); err != nil {
		t.Fatal(err)
	}
}

func TestTamperedCounterRejected(t *testing.T) {
	src := filepath.Join("sample_bundle")
	dst := t.TempDir()
	copyDir(t, src, dst)

	pbPath := filepath.Join(dst, "counters.pb")
	data, err := os.ReadFile(pbPath)
	if err != nil {
		t.Fatal(err)
	}
	var c evidencev0.Counters
	if err := proto.Unmarshal(data, &c); err != nil {
		t.Fatal(err)
	}
	c.Values["ops.completed"] = 999
	tampered, _ := proto.Marshal(&c)
	if err := os.WriteFile(pbPath, tampered, 0o644); err != nil {
		t.Fatal(err)
	}

	err = ce.ValidateBundleDir(dst)
	if err == nil {
		t.Fatal("expected validation failure")
	}
	if !ce.IsTampered(err) {
		t.Fatalf("expected tamper signal, got %v", err)
	}
}

func copyDir(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.Walk(src, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, path)
		target := filepath.Join(dst, rel)
		if info.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, info.Mode())
	})
	if err != nil {
		t.Fatal(err)
	}
}
