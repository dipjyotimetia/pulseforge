package run

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/dipjyotimetia/pulseforge/internal/adapters/temporal"
)

// With PULSEFORGE_TEMPORAL_HTTP set, temporal steps reach the real HTTP API,
// and only when its host is allowlisted.
func TestTemporalHTTPBackend(t *testing.T) {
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
	t.Setenv(temporal.EnvHTTP, srv.URL)
	t.Setenv(temporal.EnvTaskQueue, "orders")
	plan := compileYAML(t, "name: tw\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\n"+
		"capabilities:\n  - adapter: temporal\n    minContractVersion: \"0.1.0\"\n    operationKinds: [start_workflow]\n    imageDigest: \"\"\n"+
		"scenarios:\n  - name: s\n    workload: closed:1\n    slots: 1\n    steps:\n"+
		"      - name: start\n        op: temporal\n        kind: start_workflow\n        url: '{\"workflow\":\"Checkout\",\"id\":\"o-1\",\"input\":\"{}\"}'\n        timeout: 2s\n"+
		"      - end: true\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"), AllowHosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	if sum.Completed != 1 || sum.Failed != 0 {
		t.Fatalf("completed %d failed %d", sum.Completed, sum.Failed)
	}
	mu.Lock()
	got := strings.Join(paths, ",")
	mu.Unlock()
	if got != "/api/v1/namespaces/default/workflows/o-1" {
		t.Fatalf("paths %s", got)
	}

	t.Setenv(temporal.EnvHTTP, "http://temporal.internal:7243")
	if _, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out2"), AllowHosts: []string{"127.0.0.1"}}); err == nil || !strings.Contains(err.Error(), "not allowlisted") {
		t.Fatalf("unlisted Temporal host: %v", err)
	}
}
