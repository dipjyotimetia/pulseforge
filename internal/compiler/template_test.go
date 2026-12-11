package compiler

import (
	"os"
	"path/filepath"
	"testing"
)

func TestTemplateLiteralEscape(t *testing.T) {
	compileURL := func(url string) (string, []Diagnostic) {
		t.Helper()
		src := "name: u\nseed: 1\nhardEnd: 10s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
			"  - name: s\n    workload: constant:1/s\n    slots: 1\n    steps:\n" +
			"      - name: get\n        op: http\n        kind: get\n        url: '" + url + "'\n" +
			"      - end: true\n"
		path := filepath.Join(t.TempDir(), "s.yaml")
		if err := os.WriteFile(path, []byte(src), 0o600); err != nil {
			t.Fatal(err)
		}
		plan, diags, _ := Compile([]string{path}, Options{})
		if plan == nil {
			return "", diags
		}
		out := ""
		for _, sg := range plan.GetTemplates()[0].GetSegments() {
			out += string(sg.GetLiteral())
		}
		return out, nil
	}
	got, diags := compileURL(`http://127.0.0.1/q?x={{"{{"}}a}}`)
	if len(diags) > 0 || got != "http://127.0.0.1/q?x={{a}}" {
		t.Fatalf("got %q diags %v", got, diags)
	}
	if _, diags := compileURL(`http://127.0.0.1/{{"bad}}`); len(diags) == 0 || diags[0].Code != "PF009" {
		t.Fatalf("bad quoted literal: %v", diags)
	}
	if _, diags := compileURL(`http://127.0.0.1/{{ user }}`); len(diags) == 0 {
		t.Fatal("unknown identifier accepted")
	}
}
