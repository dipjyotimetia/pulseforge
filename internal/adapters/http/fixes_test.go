package httpadapter

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	adapterv0 "github.com/dipjyotimetia/pulseforge/contracts/adapter/v0"
	"github.com/dipjyotimetia/pulseforge/internal/tlsconf/tlstest"
)

type fullCapture struct {
	Status       int               `json:"status"`
	Headers      map[string]string `json:"headers"`
	Body         string            `json:"body"`
	BodyEncoding string            `json:"body_encoding"`
	Truncated    bool              `json:"truncated"`
}

func prep(t *testing.T, a *Adapter, cfg map[string]string) {
	t.Helper()
	if err := a.Prepare(context.Background(), nil, cfg); err != nil {
		t.Fatal(err)
	}
}

func tlsServer(t *testing.T, mutual bool, h http.HandlerFunc) (*httptest.Server, *tlstest.PKI) {
	t.Helper()
	pki := tlstest.New(t)
	srv := httptest.NewUnstartedServer(h)
	srv.EnableHTTP2 = true
	srv.TLS = pki.ServerConfig(mutual)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv, pki
}

// Regression (H7/H8): HTTP/2 is on by default over TLS, and tls.ca_file
// verifies a server signed by a private CA.
func TestHTTP2OverTLSWithCAFile(t *testing.T) {
	var proto atomic.Value
	srv, pki := tlsServer(t, false, func(w http.ResponseWriter, r *http.Request) {
		proto.Store(r.Proto)
		_, _ = w.Write([]byte("ok"))
	})

	a := New()
	prep(t, a, map[string]string{"allow_hosts": "127.0.0.1"})
	if out := mustExec(t, a, "", "get", map[string]any{"url": srv.URL}); out.GetStatus() == adapterv0.Status_OK {
		t.Fatal("untrusted certificate accepted without ca_file")
	}

	prep(t, a, map[string]string{"allow_hosts": "127.0.0.1", "tls.ca_file": pki.CAFile})
	out := mustExec(t, a, "", "get", map[string]any{"url": srv.URL})
	if out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("status %s %s", out.GetStatus(), out.GetErrorMessage())
	}
	if got := proto.Load(); got != "HTTP/2.0" {
		t.Fatalf("server saw %v, want HTTP/2.0", got)
	}

	prep(t, a, map[string]string{"allow_hosts": "127.0.0.1", "tls.ca_file": pki.CAFile, "http2": "false"})
	if out := mustExec(t, a, "", "get", map[string]any{"url": srv.URL}); out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("http2=false: %s", out.GetErrorMessage())
	}
	if got := proto.Load(); got != "HTTP/1.1" {
		t.Fatalf("http2=false: server saw %v", got)
	}

	prep(t, a, map[string]string{"allow_hosts": "127.0.0.1", "tls.insecure_skip_verify": "true"})
	if out := mustExec(t, a, "", "get", map[string]any{"url": srv.URL}); out.GetStatus() != adapterv0.Status_OK {
		t.Fatalf("insecure_skip_verify: %s", out.GetErrorMessage())
	}
}

// Regression (H8): a client certificate is sent for mutual TLS, adapter-wide
// or for one host only.
func TestMutualTLS(t *testing.T) {
	srv, pki := tlsServer(t, true, func(w http.ResponseWriter, r *http.Request) {
		if len(r.TLS.PeerCertificates) == 0 {
			http.Error(w, "no client cert", http.StatusForbidden)
			return
		}
		_, _ = w.Write([]byte(r.TLS.PeerCertificates[0].Subject.CommonName))
	})
	a := New()
	prep(t, a, map[string]string{"allow_hosts": "127.0.0.1", "tls.ca_file": pki.CAFile})
	if out := mustExec(t, a, "", "get", map[string]any{"url": srv.URL}); out.GetStatus() == adapterv0.Status_OK {
		t.Fatal("mTLS server accepted a client without a certificate")
	}
	for _, cfg := range []map[string]string{
		{"tls.cert_file": pki.ClientCert, "tls.key_file": pki.ClientKey},
		{"tls.hosts.127.0.0.1.cert_file": pki.ClientCert, "tls.hosts.127.0.0.1.key_file": pki.ClientKey},
	} {
		cfg["allow_hosts"] = "127.0.0.1"
		cfg["tls.ca_file"] = pki.CAFile
		prep(t, a, cfg)
		out := mustExec(t, a, "", "get", map[string]any{"url": srv.URL})
		if out.GetStatus() != adapterv0.Status_OK {
			t.Fatalf("%v: %s %s", cfg, out.GetStatus(), out.GetErrorMessage())
		}
		var c fullCapture
		_ = json.Unmarshal(out.GetCapturesJson(), &c)
		if c.Body != "client" {
			t.Fatalf("server saw %q", c.Body)
		}
	}
}

// Regression (A4): a Host header in the step sets the request's Host.
func TestHostHeaderOverride(t *testing.T) {
	var host string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { host = r.Host }))
	defer srv.Close()
	a := New()
	prep(t, a, map[string]string{"allow_hosts": hostOf(t, srv.URL)})
	out := mustExec(t, a, "", "get", map[string]any{"url": srv.URL, "headers": map[string]string{"host": "vhost.example"}})
	if out.GetStatus() != adapterv0.Status_OK || host != "vhost.example" {
		t.Fatalf("status %s host %q", out.GetStatus(), host)
	}
}

// Regression (A6): idempotency keys differ per request, and a templated key
// is kept.
func TestIdempotencyKeyPerRequest(t *testing.T) {
	var mu sync.Mutex
	var keys []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		keys = append(keys, r.Header.Get("Idempotency-Key"))
		mu.Unlock()
	}))
	defer srv.Close()
	a := New()
	prep(t, a, map[string]string{"allow_hosts": hostOf(t, srv.URL), "idempotency_key": "auto"})
	mustExec(t, a, "", "post", map[string]any{"url": srv.URL})
	mustExec(t, a, "", "post", map[string]any{"url": srv.URL})
	mustExec(t, a, "", "post", map[string]any{"url": srv.URL, "headers": map[string]string{"Idempotency-Key": "mine-1"}})
	if len(keys) != 3 || keys[0] == "" || keys[0] == keys[1] || keys[2] != "mine-1" {
		t.Fatalf("keys %q", keys)
	}
}

// Regression (H10): a body over max_body keeps its status, is drained so
// the connection is reused, and is marked truncated rather than failed.
func TestLargeBodyKeepsStatusAndConnection(t *testing.T) {
	var conns atomic.Int32
	big := bytes.Repeat([]byte("y"), 2<<20)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write(big)
	}))
	srv.Config.ConnState = func(_ net.Conn, st http.ConnState) {
		if st == http.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()
	a := New()
	prep(t, a, map[string]string{"allow_hosts": hostOf(t, srv.URL)})
	for i := 0; i < 3; i++ {
		out := mustExec(t, a, "", "get", map[string]any{"url": srv.URL})
		if out.GetStatus() != adapterv0.Status_OK || out.GetNativeCode() != 202 {
			t.Fatalf("status %s code %d %s", out.GetStatus(), out.GetNativeCode(), out.GetErrorMessage())
		}
		var c fullCapture
		if err := json.Unmarshal(out.GetCapturesJson(), &c); err != nil {
			t.Fatal(err)
		}
		if !c.Truncated || len(c.Body) != defaultMaxBody || c.Status != 202 {
			t.Fatalf("truncated %v len %d status %d", c.Truncated, len(c.Body), c.Status)
		}
	}
	if n := conns.Load(); n != 1 {
		t.Fatalf("%d connections for 3 requests; the drained connection was not reused", n)
	}
}

// Regression (A7): with captures=on_rules, capture JSON is built only for
// ops that have capture rules, and binary bodies are base64, not mangled.
func TestCapturesOnlyWhenRequested(t *testing.T) {
	bin := []byte{0xff, 0x00, 0xfe, 'a'}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write(bin) }))
	defer srv.Close()
	a := New()
	prep(t, a, map[string]string{"allow_hosts": hostOf(t, srv.URL), "captures": "on_rules"})
	out := mustExec(t, a, "", "get", map[string]any{"url": srv.URL})
	if out.GetStatus() != adapterv0.Status_OK || len(out.GetCapturesJson()) != 0 {
		t.Fatalf("status %s captures %q", out.GetStatus(), out.GetCapturesJson())
	}
	raw, _ := json.Marshal(map[string]any{"url": srv.URL})
	out, _ = a.Execute(context.Background(), "", &adapterv0.Operation{OpId: 2, Kind: "get", Payload: raw,
		Captures: []*adapterv0.CaptureRule{{RuleType: "json_pointer", Rule: "/body", JsonPointer: "/body"}}})
	var c fullCapture
	if err := json.Unmarshal(out.GetCapturesJson(), &c); err != nil {
		t.Fatal(err)
	}
	got, err := base64.StdEncoding.DecodeString(c.Body)
	if c.BodyEncoding != "base64" || err != nil || !bytes.Equal(got, bin) {
		t.Fatalf("capture %+v", c)
	}
}

// Regression (S8): the adapter's address vetting is netguard's, so IPv6
// forms that embed a metadata address are refused too.
func TestVetUsesNetguard(t *testing.T) {
	p := policy{allow: map[string]struct{}{"h": {}}}
	for _, addr := range []string{"169.254.169.254", "::169.254.169.254", "2002:a9fe:a9fe::1", "64:ff9b:1::a9fe:a9fe", "fd00:ec2::254", "0.0.0.0", "ff02::1"} {
		if err := p.vet("h", net.ParseIP(addr)); err == nil {
			t.Errorf("%s allowed", addr)
		}
	}
	for _, addr := range []string{"127.0.0.1", "::1", "10.1.2.3", "2002:5db8:d822::1"} {
		if err := p.vet("h", net.ParseIP(addr)); err != nil {
			t.Errorf("%s: %v", addr, err)
		}
	}
	p.lab = true
	if err := p.vet("h", net.ParseIP("169.254.169.254")); err != nil {
		t.Errorf("lab allowlisted metadata: %v", err)
	}
	if err := p.vet("h", net.ParseIP("0.0.0.0")); err == nil {
		t.Error("lab allowed unspecified")
	}
}

// Regression: allow_hosts entries are normalised as the other adapters'
// are: an entry with a port keeps no trailing dot, and an address is
// compared in its canonical form.
func TestAllowEntriesNormalised(t *testing.T) {
	a := New()
	prep(t, a, map[string]string{"allow_hosts": "API.example.test.:443,[::0001]:8080"})
	pol := a.policy()
	for _, h := range []string{"api.example.test", "::1"} {
		if !pol.allows(h) {
			t.Errorf("%s not allowed", h)
		}
	}
}
