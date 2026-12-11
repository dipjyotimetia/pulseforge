package run

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
)

// A login step captures a token from its JSON body; the next step sends it.
func TestOpCapturesFeedLaterSteps(t *testing.T) {
	var mu sync.Mutex
	var auths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/login":
			w.Header().Set("X-Session", "sess-9")
			_, _ = w.Write([]byte(`{"token":"tok-123","user":{"id":7}}`))
		default:
			mu.Lock()
			auths = append(auths, r.Header.Get("Authorization")+"|"+r.URL.Query().Get("u")+"|"+r.Header.Get("X-S")+"|"+r.URL.Query().Get("re"))
			mu.Unlock()
		}
	}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, "name: c\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: constant:5/s\n    overload: Drop\n    slots: 4\n    inFlight: 4\n    steps:\n"+
		"      - name: login\n        op: http\n        kind: post\n        url: "+srv.URL+"/login\n        timeout: 1s\n"+
		"        captures:\n"+
		"          - {type: json_pointer, rule: /token, slot: 0}\n"+
		"          - {type: json_pointer, rule: /body/user/id, slot: 1}\n"+
		"          - {type: header, rule: X-Session, slot: 2}\n"+
		"          - {type: regex, rule: 'tok-(\\d+)', slot: 3}\n"+
		"      - name: me\n        op: http\n        kind: get\n        url: "+srv.URL+"/me?u={{1}}&re={{3}}\n        timeout: 1s\n"+
		"        headers: {Authorization: 'Bearer {{0}}', X-S: '{{2}}'}\n"+
		"      - end: true\n")
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "o"), AllowHosts: []string{"127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	if sum.Failed != 0 || sum.Dispatched == 0 {
		t.Fatalf("failed %d dispatched %d", sum.Failed, sum.Dispatched)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(auths) == 0 || auths[0] != "Bearer tok-123|7|sess-9|123" {
		t.Fatalf("second step saw %q", auths)
	}
}
