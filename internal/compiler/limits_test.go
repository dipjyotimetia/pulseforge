package compiler

import (
	"github.com/dipjyotimetia/pulseforge/internal/canonical"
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

// The same scenario compiled through different paths has one digest, so a
// remote worker in another directory joins the same run.
func TestDigestIndependentOfPath(t *testing.T) {
	dir := t.TempDir()
	sub := filepath.Join(dir, "a", "b")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	src := "name: p\nseed: 1\nhardEnd: 2s\nallowHosts: [x.test]\nscenarios:\n  - name: s\n    workload: closed:1\n    overload: Drop\n    steps:\n      - name: get\n        op: http\n        kind: get\n        url: https://x.test/\n      - end: true\n"
	one, two := filepath.Join(dir, "p.yaml"), filepath.Join(sub, "p.yaml")
	for _, p := range []string{one, two} {
		if err := os.WriteFile(p, []byte(src), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	p1, _, err := Compile([]string{one}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	p2, _, err := Compile([]string{two}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	d1, _ := canonical.Digest(p1)
	d2, _ := canonical.Digest(p2)
	if d1 != d2 {
		t.Fatalf("digests differ by path: %x %x (%v vs %v)", d1, d2, p1.GetSourceMap(), p2.GetSourceMap())
	}
}
