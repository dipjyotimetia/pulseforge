package run

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/dipjyotimetia/typhon/internal/extadapter"
)

// The Temporal adapter runs as a sidecar (extensions/temporal): its
// options reach the real HTTP API, and only an allowlisted host is called.
func TestTemporalSidecarReachesHTTPAPI(t *testing.T) {
	if testing.Short() {
		t.Skip("builds typhon-temporal")
	}
	var mu sync.Mutex
	var paths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		_, _ = io.WriteString(w, `{"runId":"r-1"}`)
	}))
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin", "typhon-temporal")
	cmd := exec.Command("go", "build", "-buildvcs=false", "-o", bin, "./extensions/temporal/cmd/typhon-temporal")
	cmd.Dir = moduleRootDir(t)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Skipf("cannot build typhon-temporal: %v: %s", err, out)
	}
	digest, err := extadapter.FileDigest(bin)
	if err != nil {
		t.Fatal(err)
	}
	writeLockFile(t, dir, "temporal", digest)
	src := func(base string) string {
		return "name: tw\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\n" +
			"adapters:\n  temporal:\n    sidecar: {command: [./bin/typhon-temporal]}\n    kinds: [start_workflow]\n" +
			"    options: {http: '" + base + "', task_queue: orders}\n" +
			"scenarios:\n  - name: s\n    workload: closed:1\n    slots: 1\n    steps:\n" +
			"      - name: start\n        op: temporal\n        kind: start_workflow\n        payload: {workflow: Checkout, id: o-1, input: '{}'}\n        timeout: 2s\n" +
			"      - end: true\n"
	}
	sum, err := Execute(context.Background(), Config{Plan: compileIn(t, dir, src(srv.URL)), BaseDir: dir, NoProgress: true,
		OutDir: filepath.Join(dir, "out"), AllowHosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	if sum.Completed == 0 || sum.Failed != 0 {
		t.Fatalf("completed %d failed %d", sum.Completed, sum.Failed)
	}
	mu.Lock()
	got := paths[0]
	mu.Unlock()
	if got != "/api/v1/namespaces/default/workflows/o-1" {
		t.Fatalf("path %s", got)
	}

	_, err = Execute(context.Background(), Config{Plan: compileIn(t, dir, src("http://temporal.internal:7243")), BaseDir: dir, NoProgress: true,
		OutDir: filepath.Join(dir, "out2"), AllowHosts: []string{"127.0.0.1"}})
	if err == nil || !strings.Contains(err.Error(), "not allowlisted") {
		t.Fatalf("unlisted Temporal host: %v", err)
	}
}
