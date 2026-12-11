package importer

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dipjyotimetia/pulseforge/internal/compiler"
)

func TestVegetaAndK6(t *testing.T) {
	veg, err := Vegeta("# comment\n\nGET http://127.0.0.1:8080/\nPOST http://127.0.0.1:8080/items\n")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(veg, "op: http") != 2 || !strings.Contains(veg, "kind: get") || !strings.Contains(veg, "kind: post") {
		t.Fatalf("vegeta yaml:\n%s", veg)
	}
	if !strings.Contains(veg, "name: step1") || !strings.Contains(veg, "name: step2") || !strings.Contains(veg, "end: true") {
		t.Fatalf("steps:\n%s", veg)
	}
	mustValidate(t, veg)

	k6src := `
import http from "k6/http";
export default function () {
  http.get("http://127.0.0.1:8080/");
  http.post("http://127.0.0.1:8080/items", JSON.stringify({a: 1}));
}
`
	k6, err := K6(k6src)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(k6, "op: http") != 2 || !strings.Contains(k6, "kind: post") {
		t.Fatalf("k6 yaml:\n%s", k6)
	}
	mustValidate(t, k6)

	if _, err := Vegeta("GET\n"); err == nil || !strings.Contains(err.Error(), "1") {
		t.Fatalf("err %v", err)
	}
	if _, err := Vegeta("   \n# only\n"); err == nil {
		t.Fatal("expected blank vegeta error")
	}
	if _, err := K6("no calls"); err == nil {
		t.Fatal("expected blank k6 error")
	}
}

func mustValidate(t *testing.T, y string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "imported.yaml")
	if err := os.WriteFile(path, []byte(y), 0o644); err != nil {
		t.Fatal(err)
	}
	diags, err := compiler.Validate([]string{path}, compiler.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if len(diags) != 0 {
		t.Fatalf("diagnostics: %+v\n%s", diags, y)
	}
}
