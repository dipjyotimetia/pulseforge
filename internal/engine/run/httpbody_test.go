package run

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
)

// Headers, method and body reach the target, and a slot value holding a
// quote is escaped instead of breaking the JSON payload.
func TestHTTPHeadersAndBody(t *testing.T) {
	var mu sync.Mutex
	var gotMethod, gotHeader, gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		gotMethod, gotHeader, gotBody = r.Method, r.Header.Get("X-User"), string(b)
		mu.Unlock()
	}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, "name: body\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: closed:1\n    slots: 1\n    steps:\n"+
		"      - set: {slot: 0, value: 'say \"hi\"'}\n"+
		"      - name: send\n        op: http\n        kind: request\n        method: put\n        url: "+srv.URL+"/items\n"+
		"        headers:\n          X-User: '{{0}}'\n          Content-Type: application/json\n"+
		"        body: '{\"msg\": \"{{0}}\"}'\n        timeout: 2s\n"+
		"      - end: true\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "out"),
		AllowHosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	if sum.Failed != 0 || sum.Completed != 1 {
		t.Fatalf("completed %d failed %d", sum.Completed, sum.Failed)
	}
	mu.Lock()
	defer mu.Unlock()
	if gotMethod != http.MethodPut || gotHeader != `say "hi"` || gotBody != `{"msg": "say "hi""}` {
		t.Fatalf("method %q header %q body %q", gotMethod, gotHeader, gotBody)
	}
}
