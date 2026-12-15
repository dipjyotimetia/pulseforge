package run

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"sync"
	"testing"
)

// query, form and json fields encode substituted values for where they
// go: a slot holding "&", "=", "+", a space or a quote stays one value,
// where a templated URL or body would split or break on it.
func TestHTTPQueryFormAndJSON(t *testing.T) {
	type got struct {
		query       url.Values
		ctype, body string
	}
	var mu sync.Mutex
	seen := map[string]got{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		seen[r.URL.Path] = got{query: r.URL.Query(), ctype: r.Header.Get("Content-Type"), body: string(b)}
		mu.Unlock()
	}))
	t.Cleanup(srv.Close)
	const tricky = `a&b=c+d e "q"`
	plan := compileYAML(t, "name: params\nseed: 1\nhardEnd: 1s\nallowHosts: [127.0.0.1]\nscenarios:\n"+
		"  - name: s\n    workload: closed:1\n    slots: 1\n    steps:\n"+
		"      - set: {slot: 0, value: '"+tricky+"'}\n"+
		"      - {name: q, op: http, kind: get, url: '"+srv.URL+"/q?keep=1', query: {v: '{{0}}', tag: [x, 'y{{0}}']}}\n"+
		"      - {name: f, op: http, kind: post, url: '"+srv.URL+"/f', form: {name: '{{0}}'}}\n"+
		"      - {name: j, op: http, kind: post, url: '"+srv.URL+"/j', json: {msg: '{{0}}', n: 2, ok: true}}\n"+
		"      - {name: h, op: http, kind: post, url: '"+srv.URL+"/h', headers: {Content-Type: text/plain}, form: {a: b}}\n"+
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
	q := seen["/q"].query
	if q.Get("keep") != "1" || q.Get("v") != tricky || !slices.Equal(q["tag"], []string{"x", "y" + tricky}) || len(q) != 3 {
		t.Fatalf("query %v", q)
	}
	f := seen["/f"]
	form, err := url.ParseQuery(f.body)
	if err != nil || f.ctype != "application/x-www-form-urlencoded" || form.Get("name") != tricky || len(form) != 1 {
		t.Fatalf("form %q (%v) content-type %q", f.body, err, f.ctype)
	}
	j := seen["/j"]
	var doc struct {
		Msg string `json:"msg"`
		N   int    `json:"n"`
		OK  bool   `json:"ok"`
	}
	if err := json.Unmarshal([]byte(j.body), &doc); err != nil || j.ctype != "application/json" || doc.Msg != tricky || doc.N != 2 || !doc.OK {
		t.Fatalf("json %q (%v) content-type %q", j.body, err, j.ctype)
	}
	if h := seen["/h"]; h.ctype != "text/plain" || h.body != "a=b" {
		t.Fatalf("explicit content-type overridden: %+v", h)
	}
}
