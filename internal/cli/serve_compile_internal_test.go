package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A submitted plan reads data only from its own files: an absolute or
// escaping location is refused at compile, not read from the host.
func TestCompileHostedPlanConfinesData(t *testing.T) {
	outside := filepath.Join(t.TempDir(), "host.csv")
	if err := os.WriteFile(outside, []byte("hostcol\nsecret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	scenario := func(loc string) string {
		return "name: d\nhardEnd: 2s\nallowHosts: [127.0.0.1]\ndataSources:\n  - {location: " + loc + ", format: csv, selection: random}\n" +
			"scenarios:\n  - name: s\n    workload: constant:1/s\n    steps:\n      - name: get\n        op: http\n        kind: get\n        url: http://127.0.0.1:1/\n"
	}
	stage := func(t *testing.T, loc string) (string, []string) {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "plans"), 0o700); err != nil {
			t.Fatal(err)
		}
		for name, body := range map[string]string{"plans/s.yaml": scenario(loc), "plans/rows.csv": "id\n1\n", "data/up.csv": "id\n2\n"} {
			if err := os.MkdirAll(filepath.Dir(filepath.Join(dir, name)), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		return dir, []string{filepath.Join(dir, "plans", "s.yaml")}
	}
	for _, loc := range []string{outside, "../../" + filepath.Base(filepath.Dir(outside)) + "/host.csv", "/dev/zero"} {
		dir, sc := stage(t, loc)
		for _, strict := range []bool{false, true} {
			_, _, err := compileHostedPlan(dir, sc, strict)
			if err == nil || !strings.Contains(err.Error(), "inside the plan") {
				t.Fatalf("location %s (strict %v): %v", loc, strict, err)
			}
		}
	}
	for _, loc := range []string{"rows.csv", "../data/up.csv"} {
		dir, sc := stage(t, loc)
		if _, sum, err := compileHostedPlan(dir, sc, true); err != nil || len(sum) == 0 {
			t.Fatalf("location %s inside the plan: %v", loc, err)
		}
	}
}
