package httpadapter

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	adapterv0 "github.com/dipjyotimetia/typhon/contracts/adapter/v0"
)

func TestDescriptor(t *testing.T) {
	d := New().Descriptor()
	if d.GetName() != "http" || d.GetContractVersion() != "0.1.0" {
		t.Fatalf("descriptor %+v", d)
	}
	want := []string{"get", "post", "put", "patch", "delete", "request"}
	if len(d.GetKinds()) != len(want) {
		t.Fatalf("kinds = %d", len(d.GetKinds()))
	}
	for i, k := range d.GetKinds() {
		if k.GetName() != want[i] || k.GetInteractionShape() != "Call" || !strings.Contains(k.GetJsonSchema(), `"url"`) {
			t.Fatalf("kind %+v", k)
		}
	}
}

func TestKindsPhasesAndSynthetic(t *testing.T) {
	var sawSynthetic, sawKey string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawSynthetic = r.Header.Get("X-Typhon-Synthetic")
		sawKey = r.Header.Get("Idempotency-Key")
		if r.URL.Path == "/missing" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("X-Echo-Method", r.Method)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(r.Method))
	}))
	defer srv.Close()

	a := New()
	if err := a.Prepare(context.Background(), map[string]string{"token": "secret"}, map[string]string{
		"allow_hosts":     hostOf(t, srv.URL),
		"idempotency_key": "idem-1",
	}); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		kind, method, payloadMethod string
	}{
		{"get", "GET", "DELETE"},
		{"post", "POST", ""},
		{"put", "PUT", ""},
		{"patch", "PATCH", ""},
		{"delete", "DELETE", ""},
		{"request", "OPTIONS", "OPTIONS"},
	}
	for _, tc := range cases {
		payload := map[string]any{"url": srv.URL + "/" + tc.kind, "body": "hi"}
		if tc.payloadMethod != "" {
			payload["method"] = tc.payloadMethod
		}
		out := mustExec(t, a, "", tc.kind, payload)
		if out.GetStatus() != adapterv0.Status_OK {
			t.Fatalf("%s status %s (%s)", tc.kind, out.GetStatus(), out.GetErrorMessage())
		}
		cap := decode(t, out)
		if cap.Status != 200 || cap.Body != tc.method {
			t.Fatalf("%s capture %+v", tc.kind, cap)
		}
		if cap.Headers["X-Echo-Method"] != tc.method {
			t.Fatalf("%s header %+v", tc.kind, cap.Headers)
		}
		for _, key := range []string{"blocked", "dns", "connect", "tls", "sending", "waiting", "receiving"} {
			if _, ok := out.GetPhasesNano()[key]; !ok {
				t.Fatalf("%s phases missing %s: %v", tc.kind, key, out.GetPhasesNano())
			}
		}
	}
	if sawSynthetic != "1" {
		t.Fatalf("synthetic header %q", sawSynthetic)
	}
	// idempotency_key turns on a fresh key per request (A6), never one
	// shared key for the whole run.
	if len(sawKey) != 36 || strings.Count(sawKey, "-") != 4 {
		t.Fatalf("idempotency key %q", sawKey)
	}

	// A 4xx/5xx is an error by default, with the status kept for captures.
	out := mustExec(t, a, "", "get", map[string]any{"url": srv.URL + "/missing"})
	if out.GetStatus() != adapterv0.Status_ERROR || out.GetErrorClass() != "http_status" || out.GetNativeCode() != 404 {
		t.Fatalf("404: status %s class %q code %d", out.GetStatus(), out.GetErrorClass(), out.GetNativeCode())
	}
	if decode(t, out).Status != 404 {
		t.Fatalf("capture %+v", decode(t, out))
	}
	// expect_status makes a listed code or class a success.
	for _, exp := range [][]string{{"404"}, {"2xx", "4xx"}} {
		out = mustExec(t, a, "", "get", map[string]any{"url": srv.URL + "/missing", "expect_status": exp})
		if out.GetStatus() != adapterv0.Status_OK {
			t.Fatalf("expect %v: status %s", exp, out.GetStatus())
		}
	}
	out = mustExec(t, a, "", "get", map[string]any{"url": srv.URL + "/", "expect_status": []string{"201"}})
	if out.GetStatus() != adapterv0.Status_ERROR {
		t.Fatalf("200 with expect 201: status %s", out.GetStatus())
	}
}

func TestSyntheticDisabled(t *testing.T) {
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Header.Get("X-Typhon-Synthetic")
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	a := New()
	if err := a.Prepare(context.Background(), nil, map[string]string{
		"allow_hosts": hostOf(t, srv.URL),
		"synthetic":   "false",
	}); err != nil {
		t.Fatal(err)
	}
	out := mustExec(t, a, "", "get", map[string]any{"url": srv.URL})
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatal(out.GetStatus())
	}
	if got != "" {
		t.Fatalf("synthetic header present: %q", got)
	}
}

func TestCookieIsolation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/set" {
			http.SetCookie(w, &http.Cookie{Name: "sid", Value: "abc", Path: "/"})
			w.WriteHeader(http.StatusNoContent)
			return
		}
		c, err := r.Cookie("sid")
		if err != nil {
			_, _ = w.Write([]byte("none"))
			return
		}
		_, _ = w.Write([]byte(c.Value))
	}))
	defer srv.Close()
	a := New()
	if err := a.Prepare(context.Background(), nil, map[string]string{"allow_hosts": hostOf(t, srv.URL)}); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := a.OpenSession(ctx, "s1", nil); err != nil {
		t.Fatal(err)
	}
	if err := a.OpenSession(ctx, "s2", nil); err != nil {
		t.Fatal(err)
	}
	if out := mustExec(t, a, "s1", "get", map[string]any{"url": srv.URL + "/set"}); out.GetStatus() != adapterv0.Status_OK {
		t.Fatal(out.GetStatus())
	}
	if body := decode(t, mustExec(t, a, "s1", "get", map[string]any{"url": srv.URL + "/echo"})).Body; body != "abc" {
		t.Fatalf("session s1 cookie body %q", body)
	}
	if body := decode(t, mustExec(t, a, "s2", "get", map[string]any{"url": srv.URL + "/echo"})).Body; body != "none" {
		t.Fatalf("session s2 cookie body %q", body)
	}
}

func TestRedirects(t *testing.T) {
	okSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/land" {
			_, _ = w.Write([]byte("landed"))
			return
		}
		http.Redirect(w, r, "/land", http.StatusFound)
	}))
	defer okSrv.Close()
	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://192.0.2.1/nope", http.StatusFound)
	}))
	defer badSrv.Close()

	a := New()
	if err := a.Prepare(context.Background(), nil, map[string]string{"allow_hosts": hostOf(t, okSrv.URL)}); err != nil {
		t.Fatal(err)
	}
	out := mustExec(t, a, "", "get", map[string]any{"url": okSrv.URL + "/start"})
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("allowlisted redirect status %s (%s)", out.GetStatus(), out.GetErrorMessage())
	}
	if decode(t, out).Body != "landed" {
		t.Fatalf("body %q", decode(t, out).Body)
	}

	out = mustExec(t, a, "", "get", map[string]any{"url": badSrv.URL})
	if out.GetStatus() != adapterv0.Status_REJECTED {
		t.Fatalf("blocked redirect status %s (%s)", out.GetStatus(), out.GetErrorMessage())
	}
}

func TestFileURLRejected(t *testing.T) {
	a := New()
	if err := a.Prepare(context.Background(), nil, map[string]string{"allow_hosts": "file,127.0.0.1"}); err != nil {
		t.Fatal(err)
	}
	out := mustExec(t, a, "", "get", map[string]any{"url": "file:///etc/passwd"})
	if out.GetStatus() != adapterv0.Status_REJECTED {
		t.Fatalf("status %s (%s)", out.GetStatus(), out.GetErrorMessage())
	}
}

func TestMetadataIP(t *testing.T) {
	const meta = "http://169.254.169.254/"
	a := New()
	if err := a.Prepare(context.Background(), nil, map[string]string{"allow_hosts": "169.254.169.254"}); err != nil {
		t.Fatal(err)
	}
	out := mustExec(t, a, "", "get", map[string]any{"url": meta})
	if out.GetStatus() != adapterv0.Status_REJECTED {
		t.Fatalf("listed metadata without lab: %s (%s)", out.GetStatus(), out.GetErrorMessage())
	}

	lab := New()
	if err := lab.Prepare(context.Background(), nil, map[string]string{"allow_hosts": "169.254.169.254", "lab": "true"}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	raw, _ := json.Marshal(map[string]any{"url": meta})
	done := make(chan *adapterv0.Outcome, 1)
	go func() {
		out, _ := lab.Execute(ctx, "", &adapterv0.Operation{OpId: 1, Kind: "get", Payload: raw})
		done <- out
	}()
	select {
	case out := <-done:
		if out.GetStatus() == adapterv0.Status_REJECTED {
			t.Fatalf("lab allowlist rejected metadata: %s", out.GetErrorMessage())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("lab metadata request hung")
	}
}

func TestBodyLimit(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(bytesRepeat(100))
	}))
	defer srv.Close()
	a := New()
	if err := a.Prepare(context.Background(), nil, map[string]string{
		"allow_hosts": hostOf(t, srv.URL),
		"max_body":    "16",
	}); err != nil {
		t.Fatal(err)
	}
	// A body over max_body is a capture limit, not a failure (H10).
	out := mustExec(t, a, "", "get", map[string]any{"url": srv.URL})
	if out.GetStatus() != adapterv0.Status_OK || out.GetNativeCode() != 200 {
		t.Fatalf("status %s class %s code %d", out.GetStatus(), out.GetErrorClass(), out.GetNativeCode())
	}
}

func TestGeneratorFaultClass(t *testing.T) {
	emfile := &url.Error{Op: "Get", URL: "http://x", Err: &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("socket", syscall.EMFILE)}}
	st, class, _ := classify(context.Background(), emfile)
	if st != adapterv0.Status_GENERATOR_FAULT || class != "generator_fault" {
		t.Fatalf("%s %s", st, class)
	}
	noaddr := &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.EADDRNOTAVAIL)}
	st, class, _ = classify(context.Background(), noaddr)
	if st != adapterv0.Status_GENERATOR_FAULT || class != "generator_fault" {
		t.Fatalf("%s %s", st, class)
	}
	// Text without an errno of ours (a proxy's message, say) is the
	// target's failure.
	st, _, _ = classify(context.Background(), errors.New("dial tcp: socket: too many open files"))
	if st == adapterv0.Status_GENERATOR_FAULT {
		t.Fatal("text alone classified as generator fault")
	}
}

func TestRawURLPayload(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Typhon-Synthetic") != "1" {
			t.Errorf("synthetic header = %q", r.Header.Get("X-Typhon-Synthetic"))
		}
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(srv.Close)
	a := New()
	if err := a.Prepare(context.Background(), nil, map[string]string{"allow_hosts": "127.0.0.1"}); err != nil {
		t.Fatal(err)
	}
	out, err := a.Execute(context.Background(), "s", &adapterv0.Operation{
		OpId: 1, Kind: "get", Payload: []byte(srv.URL + "/raw"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("status %s %s", out.GetStatus(), out.GetErrorMessage())
	}
	body := decode(t, out)
	if body.Body != "ok" {
		t.Fatalf("body %q", body.Body)
	}
}

func TestShutdownClosesIdle(t *testing.T) {
	a := New()
	if err := a.Prepare(context.Background(), nil, map[string]string{"allow_hosts": "127.0.0.1"}); err != nil {
		t.Fatal(err)
	}
	if err := a.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}

type capBody struct {
	Status  int               `json:"status"`
	Headers map[string]string `json:"headers"`
	Body    string            `json:"body"`
}

func mustExec(t *testing.T, a *Adapter, session, kind string, payload map[string]any) *adapterv0.Outcome {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	out, err := a.Execute(context.Background(), session, &adapterv0.Operation{OpId: 1, Kind: kind, Payload: raw})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func decode(t *testing.T, out *adapterv0.Outcome) capBody {
	t.Helper()
	var c capBody
	if err := json.Unmarshal(out.GetCapturesJson(), &c); err != nil {
		t.Fatalf("captures %s: %v", out.GetCapturesJson(), err)
	}
	return c
}

func hostOf(t *testing.T, raw string) string {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return u.Hostname()
}

func bytesRepeat(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = 'x'
	}
	return b
}
