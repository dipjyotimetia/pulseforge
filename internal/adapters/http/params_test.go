package httpadapter

import (
	"encoding/json"
	"io"
	"mime"
	"mime/multipart"
	"strings"
	"testing"
)

// A query or form value must be a string or a list of strings, and only
// one of body, form and json builds the body.
func TestRequestPayloadParams(t *testing.T) {
	var p requestPayload
	if err := json.Unmarshal([]byte(`{"query":{"a":1}}`), &p); err == nil || !strings.Contains(err.Error(), `parameter "a"`) {
		t.Fatalf("number value: %v", err)
	}
	for _, raw := range []string{
		`{"body":"x","form":{"a":"b"}}`,
		`{"body":"x","json":{"a":"b"}}`,
		`{"form":{"a":"b"},"json":[1]}`,
	} {
		var p requestPayload
		if err := json.Unmarshal([]byte(raw), &p); err != nil {
			t.Fatal(err)
		}
		if err := p.buildBody(); err == nil {
			t.Fatalf("%s: accepted", raw)
		}
	}
	p = requestPayload{}
	if err := json.Unmarshal([]byte(`{"json":null,"body":"x"}`), &p); err != nil || p.buildBody() != nil || p.Body != "x" || len(p.Headers) != 0 {
		t.Fatalf("null json changed the body: %+v", p)
	}
}

// A multipart payload becomes a multipart/form-data body with the
// boundary in its Content-Type, replacing any Content-Type the step set.
func TestRequestPayloadMultipart(t *testing.T) {
	var p requestPayload
	raw := `{"headers":{"content-type":"text/plain"},"multipart":{"title":"hello","doc":{"filename":"a.txt","content_type":"text/plain","data":"aGkgdGhlcmU="}}}`
	if err := json.Unmarshal([]byte(raw), &p); err != nil {
		t.Fatal(err)
	}
	if err := p.buildBody(); err != nil {
		t.Fatal(err)
	}
	ctype := p.Headers["Content-Type"]
	mt, params, err := mime.ParseMediaType(ctype)
	if err != nil || mt != "multipart/form-data" || len(p.Headers) != 1 {
		t.Fatalf("headers %v", p.Headers)
	}
	r := multipart.NewReader(strings.NewReader(p.Body), params["boundary"])
	form, err := r.ReadForm(1 << 20)
	if err != nil {
		t.Fatal(err)
	}
	if got := form.Value["title"]; len(got) != 1 || got[0] != "hello" {
		t.Fatalf("title = %v", got)
	}
	fh := form.File["doc"]
	if len(fh) != 1 || fh[0].Filename != "a.txt" || fh[0].Header.Get("Content-Type") != "text/plain" {
		t.Fatalf("file part = %+v", fh)
	}
	f, _ := fh[0].Open()
	b, _ := io.ReadAll(f)
	if string(b) != "hi there" {
		t.Fatalf("file bytes = %q", b)
	}
	var both requestPayload
	_ = json.Unmarshal([]byte(`{"body":"x","multipart":{"a":"b"}}`), &both)
	if both.buildBody() == nil {
		t.Fatal("body with multipart accepted")
	}
}
