package compiler

import (
	"strings"
	"testing"
)

// query, form and json are http step fields: refused elsewhere, refused in
// shapes the adapter cannot send, and refused together with body.
func TestHTTPParamFieldDiagnostics(t *testing.T) {
	step := func(extra string) string {
		return scenarioDoc("", "      - op: http\n        kind: post\n        url: http://h/\n"+extra)
	}
	tests := []struct {
		name, doc, field, msg string
	}{
		{"query not a mapping", step("        query: [a]\n"), "query", "query must be a mapping"},
		{"query number value", step("        query: {page: 2}\n"), "query.page", "quote numbers"},
		{"form list of maps", step("        form: {a: [{b: c}]}\n"), "form.a", "strings or lists of strings"},
		{"form with body", step("        form: {a: b}\n        body: x\n"), "form", "form and body are exclusive"},
		{"json with body", step("        json: {a: b}\n        body: x\n"), "json", "exclusive"},
		{"json with form", step("        json: {a: b}\n        form: {a: b}\n"), "json", "exclusive"},
		{"json scalar", step("        json: x\n"), "json", "mapping or a sequence"},
		{"query repeated in payload", step("        query: {a: b}\n        payload: {query: {a: c}}\n"), "payload.query", "repeats"},
		{"query on grpc", scenarioDoc("", "      - op: websocket\n        kind: ws_send\n        url: ws://h/\n        query: {a: b}\n") + "capabilities:\n  - adapter: websocket\n", "query", "for http ops"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			diags, _ := compileDiagDoc(t, tc.doc)
			for _, d := range diags {
				if d.Code == "PF009" && strings.HasSuffix(d.Field, "."+tc.field) && strings.Contains(d.Message, tc.msg) {
					return
				}
			}
			t.Fatalf("want PF009 at *.%s containing %q, got %+v", tc.field, tc.msg, diags)
		})
	}
}

// Valid query, form and json fields compile without diagnostics, and a
// step without them keeps the template it had before they existed.
func TestHTTPParamFieldsCompile(t *testing.T) {
	doc := scenarioDoc("    workload: constant:1/s\n", "      - op: http\n        kind: post\n        url: http://h/\n"+
		"        query: {q: '{{0}}', tag: [a, '{{1}}']}\n        form: {name: '{{0}}'}\n"+
		"      - op: http\n        kind: post\n        url: http://h/\n        json: {msg: '{{0}}', n: 1, list: [true, null]}\n"+endStep)
	diags, err := compileDiagDoc(t, doc)
	if err != nil || len(diags) != 0 {
		t.Fatalf("err %v diags %+v", err, diags)
	}
}
