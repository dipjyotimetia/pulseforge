package compiler

import (
	"os"
	"path/filepath"
	"testing"
)

func compileUsers(t *testing.T, users string) (string, []Diagnostic) {
	t.Helper()
	src := "name: u\nseed: 1\nhardEnd: 10s\nallowHosts: [127.0.0.1]\nscenarios:\n" +
		"  - name: s\n" + users + "    slots: 1\n    steps:\n" +
		"      - name: get\n        op: http\n        kind: get\n        url: http://127.0.0.1/x\n" +
		"      - end: true\n"
	path := filepath.Join(t.TempDir(), "s.yaml")
	if err := os.WriteFile(path, []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	plan, diags, _ := Compile([]string{path}, Options{})
	if plan == nil {
		return "", diags
	}
	return plan.GetScenarios()[0].GetWorkloadModel(), diags
}

func TestUsersBlock(t *testing.T) {
	for _, tc := range []struct {
		name, users, want, code string
	}{
		{"count", "    users: {count: 5}\n", "vus:5", ""},
		{"ramp", "    users: {count: 5, rampUp: 30s, think: 1s}\n", "vus:5,think=1s,rampUp=30s", ""},
		{"stages", "    users:\n      start: 1\n      think: 200ms\n      stages:\n        - {duration: 1m, target: 8}\n        - {duration: 30s, target: 0}\n",
			"vustages:1,1m:8,30s:0,think=200ms", ""},
		{"raw token", "    workload: vustages:0,10s:3\n", "vustages:0,10s:3", ""},
		{"with workload", "    workload: vus:2\n    users: {count: 5}\n", "", "PF016"},
		{"count and stages", "    users:\n      count: 3\n      stages:\n        - {duration: 1s, target: 2}\n", "", "PF016"},
		{"ramp with stages", "    users:\n      rampUp: 3s\n      stages:\n        - {duration: 1s, target: 2}\n", "", "PF016"},
		{"start without stages", "    users: {count: 3, start: 1}\n", "", "PF016"},
		{"no count", "    users: {think: 1s}\n", "", "PF009"},
		{"zero count", "    users: {count: 0}\n", "", "PF009"},
		{"bad ramp", "    users: {count: 3, rampUp: soon}\n", "", "PF016"},
		{"stage target text", "    users:\n      stages:\n        - {duration: 1s, target: lots}\n", "", "PF009"},
		{"empty stages", "    users:\n      stages: []\n", "", "PF009"},
		{"never any user", "    users:\n      stages:\n        - {duration: 1s, target: 0}\n", "", "PF016"},
		{"not a mapping", "    users: 5\n", "", "PF009"},
		{"iterations", "    users: {count: 5, iterations: 10}\n", "vus:5,iterations=10", ""},
		{"iterations with ramp", "    users: {count: 5, rampUp: 30s, think: 1s, iterations: 10}\n", "vus:5,think=1s,rampUp=30s,iterations=10", ""},
		{"raw iterations token", "    workload: vus:2,iterations=3\n", "vus:2,iterations=3", ""},
		{"zero iterations", "    users: {count: 5, iterations: 0}\n", "", "PF009"},
		{"negative iterations", "    users: {count: 5, iterations: -1}\n", "", "PF009"},
		{"text iterations", "    users: {count: 5, iterations: many}\n", "", "PF009"},
		{"iterations with stages", "    users:\n      iterations: 3\n      stages:\n        - {duration: 1s, target: 2}\n", "", "PF016"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, diags := compileUsers(t, tc.users)
			if tc.code == "" {
				if len(diags) > 0 || got != tc.want {
					t.Fatalf("workload %q diags %v, want %q", got, diags, tc.want)
				}
				return
			}
			found := false
			for _, d := range diags {
				found = found || d.Code == tc.code
			}
			if !found {
				t.Fatalf("diags %v, want %s", diags, tc.code)
			}
		})
	}
}
