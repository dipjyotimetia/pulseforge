package importer

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	"github.com/dipjyotimetia/pulseforge/internal/compiler"
)

// validateImported compiles an importer's output. An importer that returns
// no error must emit a plan the compiler accepts.
func validateImported(t *testing.T, kind, in, y string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "imported.yaml")
	if err := os.WriteFile(path, []byte(y), 0o600); err != nil {
		t.Fatal(err)
	}
	diags, err := compiler.Validate([]string{path}, compiler.Options{})
	if err != nil || len(diags) != 0 {
		t.Fatalf("%s import of %q produced a plan that does not compile: err=%v diags=%v\n---\n%s", kind, in, err, diags, y)
	}
}

func readSeed(f *testing.F, name string) string {
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		f.Fatal(err)
	}
	return string(b)
}

func FuzzImportHAR(f *testing.F) {
	f.Add(readSeed(f, "capture.har"))
	f.Add(`{"log":{"entries":[{"request":{"method":"GET","url":"http://a.test/x","headers":[]},"response":{"status":200}}]}}`)
	f.Fuzz(func(t *testing.T, in string) {
		y, err := HAR(in, HAROptions{KeepPauses: true})
		if err != nil {
			return
		}
		validateImported(t, "har", in, y)
	})
}

func FuzzImportJMX(f *testing.F) {
	f.Add(readSeed(f, "plan.jmx"))
	f.Add(richJMX)
	f.Fuzz(func(t *testing.T, in string) {
		y, err := JMeter(in)
		if err != nil {
			return
		}
		validateImported(t, "jmx", in, y)
	})
}

func FuzzImportPostman(f *testing.F) {
	f.Add(pmCollectionJSON)
	f.Fuzz(func(t *testing.T, in string) {
		y, err := Postman(in)
		if err != nil {
			return
		}
		validateImported(t, "postman", in, y)
	})
}

func FuzzImportOpenAPI(f *testing.F) {
	f.Add(oaDoc)
	f.Fuzz(func(t *testing.T, in string) {
		y, err := OpenAPI(in)
		if err != nil {
			return
		}
		validateImported(t, "openapi", in, y)
	})
}

func FuzzImportK6(f *testing.F) {
	f.Add("import http from \"k6/http\";\nexport default function () {\n  http.get(\"http://127.0.0.1:8080/\");\n  http.post(\"http://127.0.0.1:8080/items\", JSON.stringify({a: 1}));\n}\n")
	f.Add("const BASE = __ENV.BASE_URL || 'https://api.shop.test';\nexport const options = { vus: 5, duration: '30s' };\nexport default function () { const r = http.get(`${BASE}/v1/items?x=${1}`, {headers: {'X-A': 'b'}}); check(r, {'ok': (r) => r.status === 200}); sleep(1); }\n")
	f.Fuzz(func(t *testing.T, in string) {
		y, err := K6(in)
		if err != nil {
			return
		}
		validateImported(t, "k6", in, y)
	})
}

func FuzzImportVegeta(f *testing.F) {
	f.Add("GET http://127.0.0.1:8080/\nX-A: b\nPOST http://127.0.0.1:8080/items\n")
	f.Fuzz(func(t *testing.T, in string) {
		y, err := Vegeta(in)
		if err != nil {
			return
		}
		validateImported(t, "vegeta", in, y)
	})
}

// TestK6UnterminatedStringIsAnError: an unterminated string or template
// literal used to leave the parser past the end of the source and panic.
func TestK6UnterminatedStringIsAnError(t *testing.T) {
	for _, in := range []string{`http.post("`, `http.get('http://a.test/`, "http.get(`x"} {
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("K6(%q) panicked: %v", in, r)
				}
			}()
			if _, err := K6(in); err == nil {
				t.Errorf("K6(%q): no error", in)
			}
		}()
	}
}

func harJSON(method, rawURL, hname, hval, mime, body string, status int) string {
	type nv struct {
		Name  string `json:"name"`
		Value string `json:"value"`
	}
	e := map[string]any{
		"request": map[string]any{
			"method":   method,
			"url":      rawURL,
			"headers":  []nv{{hname, hval}},
			"postData": map[string]any{"mimeType": mime, "text": body},
		},
		"response": map[string]any{"status": status, "headers": []nv{}, "content": map[string]any{"mimeType": "application/json", "text": `{"token":"abc"}`}},
	}
	b, _ := json.Marshal(map[string]any{"log": map[string]any{"entries": []any{e}}})
	return string(b)
}

// FuzzImportHARFields fuzzes the recorded values inside a well-formed HAR.
func FuzzImportHARFields(f *testing.F) {
	f.Add("POST", "http://a.test/x?y=1", "X-A", "b", "application/json", `{"a":"{{b}}"}`, 200)
	f.Add("GET", "https://a.test/{{x}}/é", "Authorization", "Bearer abc", "text/plain", "slot0 {", 404)
	f.Fuzz(func(t *testing.T, method, rawURL, hname, hval, mime, body string, status int) {
		for _, v := range []string{method, rawURL, hname, hval, mime, body} {
			if !utf8.ValidString(v) {
				return // JSON cannot carry it as written
			}
		}
		in := harJSON(method, rawURL, hname, hval, mime, body, status)
		y, err := HAR(in, HAROptions{})
		if err != nil {
			return
		}
		validateImported(t, "har", in, y)
		req, ok := renderFirstOp(t, y)
		if !ok {
			return
		}
		if req.URL != rawURL {
			t.Fatalf("recorded url %q replays as %q\n%s", rawURL, req.URL, y)
		}
		if method == "POST" || method == "PUT" || method == "PATCH" {
			if req.Body != body && !strings.Contains(mime, "form") {
				t.Fatalf("recorded body %q replays as %q\n%s", body, req.Body, y)
			}
		}
		if v, ok := req.Headers[hname]; ok && v != hval {
			t.Fatalf("recorded header %q=%q replays as %q\n%s", hname, hval, v, y)
		}
	})
}

type renderedReq struct {
	URL     string            `json:"url"`
	Method  string            `json:"method"`
	Headers map[string]string `json:"headers"`
	Body    string            `json:"body"`
}

// renderFirstOp compiles y and renders the first op's request template
// when it holds only literal text (no slots or secrets).
func renderFirstOp(t *testing.T, y string) (renderedReq, bool) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "p.yaml")
	if err := os.WriteFile(path, []byte(y), 0o600); err != nil {
		t.Fatal(err)
	}
	plan, _, err := compiler.Compile([]string{path}, compiler.Options{})
	if err != nil {
		return renderedReq{}, false
	}
	for _, st := range plan.GetSteps() {
		if st.GetOpcode() != planv0.Opcode_OP {
			continue
		}
		var raw []byte
		for _, seg := range plan.GetTemplates()[st.GetTemplateId()].GetSegments() {
			lit, ok := seg.GetPart().(*planv0.TemplateSegment_Literal)
			if !ok {
				return renderedReq{}, false
			}
			raw = append(raw, lit.Literal...)
		}
		var r renderedReq
		if len(raw) > 0 && raw[0] == '{' {
			if err := json.Unmarshal(raw, &r); err != nil {
				t.Fatalf("request template is not JSON: %v\n%s", err, raw)
			}
			return r, true
		}
		return renderedReq{URL: string(raw)}, true
	}
	return renderedReq{}, false
}
