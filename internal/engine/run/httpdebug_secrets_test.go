package run

import (
	"net/http"
	"net/url"
	"strings"
	"testing"

	planv0 "github.com/dipjyotimetia/pulseforge/contracts/plan/v0"
	httpadapter "github.com/dipjyotimetia/pulseforge/internal/adapters/http"
)

// A resolved secret in a URL must not appear in --http-debug output in any
// form: re-encoding the query spells a secret holding '+', '/' or '='
// differently, and a URL may carry it already escaped.
func TestHTTPDebugRedactsEncodedURLSecrets(t *testing.T) {
	const secret = "Zm9v+YmFy/YmF6=="
	r := newRedactor(map[string]string{"secret://env/API": secret})
	for _, u := range []string{
		"https://api.example.com/v1/items?access=" + secret,
		"https://api.example.com/v1/items?access=" + url.QueryEscape(secret),
		"https://api.example.com/v1/items?access=Zm9v%2BYmFy/YmF6==",
		"https://api.example.com/v1/" + url.PathEscape(secret) + "/items",
		"https://api.example.com/v1/Zm9v%2BYmFy%2FYmF6==/items",
	} {
		ex := httpadapter.Exchange{
			Method:        "GET",
			URL:           u,
			RequestHeader: http.Header{},
			Status:        "200 OK",
			StatusCode:    200,
		}
		out := formatExchange(ex, r)
		for _, form := range []string{secret, "Zm9v+YmFy%2FYmF6%3D%3D", "Zm9v YmFy", "YmFy%2FYmF6", "Zm9v%2BYmFy"} {
			if strings.Contains(out, form) {
				t.Fatalf("secret leaked as %q in debug output for %s:\n%s", form, u, out)
			}
		}
	}
}

// The url.template span attribute keeps scheme, host and templated path but
// not the user info, query or fragment, which may carry credentials.
func TestURLTemplateSpanAttrDropsCredentials(t *testing.T) {
	tmpl := &planv0.Template{Segments: []*planv0.TemplateSegment{
		{Part: &planv0.TemplateSegment_Literal{Literal: []byte(`{"method":"GET","url":"https://svc:hunter2@api.example.com/v1/items?api_key=k-12345&id=`)}},
		{Part: &planv0.TemplateSegment_Slot{}},
		{Part: &planv0.TemplateSegment_Literal{Literal: []byte(`"}`)}},
	}}
	_, urlTemplate := templateTarget(tmpl)
	if urlTemplate == "" {
		t.Fatal("no url template")
	}
	for _, s := range []string{"hunter2", "k-12345"} {
		if strings.Contains(urlTemplate, s) {
			t.Fatalf("url.template span attribute %q carries credential %q", urlTemplate, s)
		}
	}
	if want := "https://api.example.com/v1/items"; urlTemplate != want {
		t.Fatalf("url.template = %q, want %q", urlTemplate, want)
	}
	for in, want := range map[string]string{
		"https://u:p@{var}.example.com/a/{var}?k={var}#f": "https://{var}.example.com/a/{var}",
		"http://host/p@x?y":  "http://host/p@x",
		"/rel/{var}?token=t": "/rel/{var}",
	} {
		if got := stripURLSecrets(in); got != want {
			t.Errorf("stripURLSecrets(%q) = %q, want %q", in, got, want)
		}
	}
}
