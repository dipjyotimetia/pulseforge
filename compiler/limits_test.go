package compiler

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestFlowDepth(t *testing.T) {
	cases := map[string]int{
		"a: [1, [2, {b: 3}]]\n":         3,
		"a: \"[[[[\"\nb: [1]\n":         1,
		"desc: it's [fine]\nx: [[1]]\n": 2,
		"# [[[[[\nx: 1\n":               0,
		"x: '[[[' # [[[\ny: {a: [1]}\n": 2,
	}
	for src, want := range cases {
		if got := flowDepth([]byte(src)); got != want {
			t.Errorf("flowDepth(%q) = %d, want %d", src, got, want)
		}
	}
}

func TestCompileRefusesDeepAndHugeYAML(t *testing.T) {
	dir := t.TempDir()
	deep := filepath.Join(dir, "deep.yaml")
	if err := os.WriteFile(deep, []byte("name: x\nv: "+strings.Repeat("[", 10000)+strings.Repeat("]", 10000)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, diags, err := Compile([]string{deep}, Options{}); err == nil && len(diags) == 0 {
		t.Fatal("deeply nested YAML compiled")
	}
	huge := filepath.Join(dir, "huge.yaml")
	if err := os.WriteFile(huge, []byte("name: x\n#"+strings.Repeat("a", MaxScenarioBytes)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Compile([]string{huge}, Options{}); err == nil || !strings.Contains(err.Error(), "limit") {
		t.Fatalf("oversized YAML: %v", err)
	}
}
