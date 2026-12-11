package importer

import (
	"errors"
	"strings"
	"testing"
)

func TestVegetaHeadersAndBodies(t *testing.T) {
	src := "GET https://api.test/a\nX-Trace: 1\nAuthorization: Bearer abc\n\nPOST https://api.test/b\nContent-Type: application/json\n@body.json\n"
	y, err := VegetaWith(src, VegetaOptions{ReadBody: func(p string) ([]byte, error) {
		if p != "body.json" {
			return nil, errors.New("unexpected " + p)
		}
		return []byte(`{"k":"v"}`), nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"X-Trace: \"1\"", "Authorization: \"Bearer abc\"", "kind: post", `body: "{\"k\":\"v\"}"`, "Content-Type: application/json"} {
		if !strings.Contains(y, want) {
			t.Errorf("missing %q in\n%s", want, y)
		}
	}
	mustValidate(t, y)
	y, err = Vegeta(src)
	if err != nil || !strings.Contains(y, "body file body.json of step 2 not read") {
		t.Fatalf("without a reader the body must be noted: %v\n%s", err, y)
	}
	if _, err := Vegeta("GET https://api.test/a\nnot a header line\n"); err == nil || !strings.Contains(err.Error(), "line 2") {
		t.Fatalf("bad line: %v", err)
	}
}
