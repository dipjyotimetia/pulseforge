package cli_test

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/dipjyotimetia/pulseforge/internal/cli"
)

// A declared secret fills {{secret.NAME}} at run start; a missing one stops
// the run before any request.
func TestSecretInRequestHeader(t *testing.T) {
	var good, bad atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == `Bearer s3"cret` {
			good.Add(1)
		} else {
			bad.Add(1)
		}
	}))
	defer srv.Close()
	dir := t.TempDir()
	plan := filepath.Join(dir, "s.yaml")
	src := "name: sec\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nsecrets: [\"secret://env/PF_TEST_TOKEN\"]\nscenarios:\n  - name: s\n    workload: constant:10/s\n    overload: Drop\n    inFlight: 4\n    steps:\n" +
		"      - name: get\n        op: http\n        kind: get\n        url: " + srv.URL + "/\n        headers:\n          Authorization: \"Bearer {{secret.PF_TEST_TOKEN}}\"\n        timeout: 2s\n      - end: true\n"
	if err := os.WriteFile(plan, []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PF_TEST_TOKEN", `s3"cret`)
	if code := cli.Execute([]string{"run", plan, "--out", filepath.Join(dir, "a"), "--quiet"}); code != 0 && code != 2 {
		t.Fatalf("run exit %d", code)
	}
	if good.Load() == 0 || bad.Load() != 0 {
		t.Fatalf("good %d bad %d", good.Load(), bad.Load())
	}
	raw, _ := os.ReadFile(filepath.Join(dir, "a", "plan.pb"))
	if len(raw) == 0 || bytes.Contains(raw, []byte(`s3"cret`)) {
		t.Fatal("the secret value is in the plan")
	}

	os.Unsetenv("PF_TEST_TOKEN")
	before := good.Load() + bad.Load()
	if code := cli.Execute([]string{"run", plan, "--out", filepath.Join(dir, "b"), "--quiet"}); code != 3 {
		t.Fatalf("missing secret exit %d, want 3", code)
	}
	if good.Load()+bad.Load() != before {
		t.Fatal("requests sent without the secret")
	}
}
