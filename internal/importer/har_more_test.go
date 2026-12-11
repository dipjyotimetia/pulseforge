package importer

import (
	"strings"
	"testing"
)

func TestHARCorrelationStatusAndWebSockets(t *testing.T) {
	src := `{"log":{"entries":[
 {"request":{"method":"POST","url":"https://shop.test/login","headers":[{"name":"Content-Type","value":"application/json"}],"postData":{"mimeType":"application/json","text":"{}"}},
  "response":{"status":200,"headers":[{"name":"X-Csrf-Token","value":"csrf-0123456789"}],"content":{"mimeType":"application/json","text":"{\"data\":{\"access_token\":\"eyJabc.def.ghi\"}}"}}},
 {"request":{"method":"GET","url":"https://shop.test/page","headers":[]},
  "response":{"status":200,"headers":[],"content":{"mimeType":"text/html","text":"<meta name=\"form-token\" content=\"ft-9876543210\">"}}},
 {"request":{"method":"GET","url":"https://shop.test/api/me?t=eyJabc.def.ghi","headers":[{"name":"Authorization","value":"Bearer eyJabc.def.ghi"},{"name":"X-CSRF-Token","value":"csrf-0123456789"}]},
  "response":{"status":404,"headers":[],"content":{"mimeType":"application/json","text":"{}"}}},
 {"request":{"method":"POST","url":"https://shop.test/form","headers":[{"name":"X-XSRF-TOKEN","value":"ft-9876543210"},{"name":"Authorization","value":"Bearer never-issued-token"}]},
  "response":{"status":304,"headers":[],"content":{"mimeType":"text/html","text":""}}},
 {"request":{"method":"GET","url":"wss://shop.test/live","headers":[]},"response":{"status":101,"headers":[],"content":{}}}
]}}`
	y, err := HAR(src, HAROptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"{type: json_pointer, rule: /body/data/access_token, slot: 0}",
		"{type: header, rule: X-Csrf-Token, slot: 1}",
		`form-token\" content=\"([^\"'<>\\s&]+)", slot: 2}`,
		`Authorization: "Bearer {{0}}"`,
		`X-CSRF-Token: "{{1}}"`,
		`X-XSRF-TOKEN: "{{2}}"`,
		`url: "https://shop.test/api/me?t={{0}}"`,
		"expectStatus: [\"2xx\"]",
		"expectStatus: [404]",
		"# recorded status 404",
		"expectStatus: [\"2xx\", 304]",
		"Correlation hint: step 4 sends a recorded bearer token that no recorded response issued",
		"1 WebSocket connections were recorded and not replayed (wss://shop.test/live)",
	} {
		if !strings.Contains(y, want) {
			t.Errorf("missing %q in\n%s", want, y)
		}
	}
	if strings.Contains(y, "eyJabc") || strings.Contains(y, "csrf-0123456789\"") {
		t.Errorf("correlated tokens must not stay literal:\n%s", y)
	}
	mustValidate(t, y)
}
