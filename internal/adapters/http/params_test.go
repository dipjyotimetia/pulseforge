package httpadapter

import (
	"encoding/json"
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
