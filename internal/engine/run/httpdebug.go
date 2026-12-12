package run

import (
	"bytes"
	"cmp"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"

	httpadapter "github.com/dipjyotimetia/pulseforge/internal/adapters/http"
)

// setHTTPDebug prints the first cfg.HTTPDebugN HTTP exchanges to
// cfg.HTTPDebug: method, URL, status, headers and the start of each body.
// Credentials are redacted: the values of resolved secrets wherever they
// appear, sensitive headers, query parameters and JSON or form fields.
func setHTTPDebug(a *httpadapter.Adapter, cfg Config, secrets map[string]string) {
	if cfg.HTTPDebug == nil || cfg.HTTPDebugN <= 0 {
		return
	}
	r := newRedactor(secrets)
	var (
		mu sync.Mutex
		n  int
	)
	a.SetDebug(cfg.HTTPDebugN, func(ex httpadapter.Exchange) {
		text := formatExchange(ex, r)
		mu.Lock()
		defer mu.Unlock()
		n++
		fmt.Fprintf(cfg.HTTPDebug, "--- http #%d %s", n, text)
	})
}

func formatExchange(ex httpadapter.Exchange, r *redactor) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s %s\n", ex.Method, r.url(ex.URL))
	writeHeaders(&b, "> ", ex.RequestHeader, r)
	if ex.RequestBody != "" {
		body := ex.RequestBody
		cut := false
		if len(body) > httpadapter.DebugBodyLimit {
			body, cut = body[:httpadapter.DebugBodyLimit], true
		}
		writeBody(&b, "> ", []byte(body), cut, r)
	}
	if ex.Err != nil {
		fmt.Fprintf(&b, "< error: %s\n", r.text(ex.Err.Error()))
		return b.String()
	}
	fmt.Fprintf(&b, "< %s\n", ex.Status)
	writeHeaders(&b, "< ", ex.ResponseHeader, r)
	if len(ex.ResponseBody) > 0 {
		writeBody(&b, "< ", ex.ResponseBody, ex.BodyTruncated, r)
	}
	return b.String()
}

func writeHeaders(b *strings.Builder, prefix string, h http.Header, r *redactor) {
	names := make([]string, 0, len(h))
	for k := range h {
		names = append(names, k)
	}
	slices.Sort(names)
	for _, k := range names {
		for _, v := range h[k] {
			fmt.Fprintf(b, "%s%s: %s\n", prefix, k, r.header(k, v))
		}
	}
}

func writeBody(b *strings.Builder, prefix string, body []byte, truncated bool, r *redactor) {
	if !utf8.Valid(body) && !truncated || bytes.IndexByte(body, 0) >= 0 {
		fmt.Fprintf(b, "%s[%d bytes of binary body]\n", prefix, len(body))
		return
	}
	text := r.body(string(body))
	b.WriteString(prefix + "\n")
	for line := range strings.SplitSeq(strings.TrimRight(text, "\n"), "\n") {
		b.WriteString(prefix + line + "\n")
	}
	if truncated {
		fmt.Fprintf(b, "%s... (body truncated at %d bytes)\n", prefix, len(body))
	}
}

const redacted = "[redacted]"

type redactor struct {
	secrets []string
}

func newRedactor(secrets map[string]string) *redactor {
	r := &redactor{}
	for _, v := range secrets {
		if v != "" {
			r.secrets = append(r.secrets, v)
		}
	}
	// Longest first, so a secret that contains another is replaced whole.
	slices.SortFunc(r.secrets, func(a, b string) int { return cmp.Compare(len(b), len(a)) })
	return r
}

// text replaces every resolved secret value, raw or in its URL-escaped
// forms (a URL may carry an already-escaped secret).
func (r *redactor) text(s string) string {
	for _, v := range r.secrets {
		s = strings.ReplaceAll(s, v, "[secret]")
		if e := url.QueryEscape(v); e != v {
			s = strings.ReplaceAll(s, e, "[secret]")
		}
		if e := url.PathEscape(v); e != v {
			s = strings.ReplaceAll(s, e, "[secret]")
		}
	}
	return s
}

// sensitiveName reports whether a header, query or field name usually
// carries a credential.
func sensitiveName(name string) bool {
	n := strings.ToLower(name)
	if n == "idempotency-key" {
		return false
	}
	for _, w := range []string{"auth", "token", "secret", "password", "passwd", "cookie", "session", "api-key", "api_key", "apikey", "signature", "credential", "csrf", "xsrf"} {
		if strings.Contains(n, w) {
			return true
		}
	}
	return n == "key" || n == "sig" || strings.HasSuffix(n, "-key") || strings.HasSuffix(n, "_key")
}

func (r *redactor) header(name, value string) string {
	if sensitiveName(name) {
		// Keep the scheme of an Authorization header: it helps debugging
		// and is not secret.
		if scheme, _, ok := strings.Cut(value, " "); ok && strings.EqualFold(name, "authorization") && len(scheme) < 16 {
			return scheme + " " + redacted
		}
		return redacted
	}
	return r.text(value)
}

func (r *redactor) url(raw string) string {
	// Scrub the raw form first: parsing reads '+' in a query as a space.
	raw = r.text(raw)
	u, err := url.Parse(raw)
	if err != nil {
		return r.text(raw)
	}
	if u.User != nil {
		u.User = url.User(redacted)
	}
	// Redact decoded parts before re-encoding: escaping changes how a
	// secret holding '+', '/' or '=' is spelled.
	u.Path, u.RawPath = r.text(u.Path), ""
	u.Fragment, u.RawFragment = r.text(u.Fragment), ""
	if u.RawQuery != "" {
		q := u.Query()
		out := make(url.Values, len(q))
		for k, vs := range q {
			if sensitiveName(k) {
				out[r.text(k)] = []string{redacted}
				continue
			}
			for _, v := range vs {
				out[r.text(k)] = append(out[r.text(k)], r.text(v))
			}
		}
		u.RawQuery = out.Encode()
	}
	return r.text(u.String())
}

var (
	jsonSecretField = regexp.MustCompile(`(?i)("[a-z0-9_\-]*(?:password|passwd|token|secret|api_?key|credential|session)[a-z0-9_\-]*"\s*:\s*)"(?:[^"\\]|\\.)*"`)
	formSecretField = regexp.MustCompile(`(?i)(^|&)([a-z0-9_\-]*(?:password|passwd|token|secret|api_?key|credential)[a-z0-9_\-]*=)[^&\s]*`)
)

func (r *redactor) body(s string) string {
	s = r.text(s)
	s = jsonSecretField.ReplaceAllString(s, `$1"`+redacted+`"`)
	s = formSecretField.ReplaceAllString(s, `$1$2`+redacted)
	return s
}
