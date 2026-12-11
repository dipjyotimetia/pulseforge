package run

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

// --http-debug prints the first N exchanges with method, URL, status,
// headers and body, and never a credential.
func TestHTTPDebugPrintsRedactedExchanges(t *testing.T) {
	t.Setenv("PF_DEBUG_TOKEN", "s3cr3t-value")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Set-Cookie", "sid=abc123")
		w.Header().Set("X-Trace", "t-1")
		_, _ = w.Write([]byte(`{"access_token":"tok-999","echo":"` + r.Header.Get("X-Echo") + `"}`))
	}))
	t.Cleanup(srv.Close)
	plan := compileYAML(t, "name: c\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nsecrets: [secret://env/PF_DEBUG_TOKEN]\nscenarios:\n"+
		"  - name: s\n    workload: constant:8/s\n    overload: Drop\n    slots: 1\n    inFlight: 4\n    steps:\n"+
		"      - name: post\n        op: http\n        kind: post\n        url: "+srv.URL+"/login?api_key=k1&page=2\n        timeout: 1s\n"+
		"        headers: {Authorization: 'Bearer {{secret.PF_DEBUG_TOKEN}}', X-Echo: 'v={{secret.PF_DEBUG_TOKEN}}'}\n"+
		"        body: '{\"user\":\"u\",\"password\":\"hunter2\"}'\n"+
		"      - end: true\n")
	var out bytes.Buffer
	sum, err := Execute(context.Background(), Config{Plan: plan, OutDir: filepath.Join(t.TempDir(), "o"), AllowHosts: []string{"127.0.0.1"},
		HTTPDebug: &out, HTTPDebugN: 2})
	if err != nil {
		t.Fatal(err)
	}
	text := out.String()
	if n := strings.Count(text, "--- http #"); n != 2 || sum.Dispatched < 3 {
		t.Fatalf("want exactly 2 exchanges of %d journeys, got %d:\n%s", sum.Dispatched, n, text)
	}
	for _, want := range []string{"POST http://127.0.0.1", "/login?api_key=%5Bredacted%5D&page=2", "< 200 OK", "> Authorization: Bearer [redacted]",
		"> X-Echo: v=[secret]", `"password":"[redacted]"`, "< Set-Cookie: [redacted]", "< X-Trace: t-1", `"access_token":"[redacted]"`, `"echo":"v=[secret]"`} {
		if !strings.Contains(text, want) {
			t.Errorf("missing %q in:\n%s", want, text)
		}
	}
	for _, leak := range []string{"s3cr3t-value", "hunter2", "tok-999", "abc123", "k1&"} {
		if strings.Contains(text, leak) {
			t.Errorf("leaked %q:\n%s", leak, text)
		}
	}
}
