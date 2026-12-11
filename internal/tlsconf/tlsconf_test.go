package tlsconf_test

import (
	"crypto/tls"
	"testing"

	"github.com/dipjyotimetia/pulseforge/internal/tlsconf"
	"github.com/dipjyotimetia/pulseforge/internal/tlsconf/tlstest"
)

func TestParseDefaultsAndHosts(t *testing.T) {
	pki := tlstest.New(t)
	s, err := tlsconf.Parse(map[string]string{
		"tls.ca_file":                           pki.CAFile,
		"tls.min_version":                       "1.3",
		"tls.hosts.api.example.com.server_name": "internal.example",
		"tls.hosts.api.example.com.cert_file":   pki.ClientCert,
		"tls.hosts.api.example.com.key_file":    pki.ClientKey,
		"allow_hosts":                           "x",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !s.Configured {
		t.Fatal("not configured")
	}
	d := s.For("other")
	if d.MinVersion != tls.VersionTLS13 || d.RootCAs == nil || len(d.Certificates) != 0 || d.ServerName != "" {
		t.Fatalf("default %+v", d)
	}
	h := s.For("API.example.com.")
	if h.ServerName != "internal.example" || h.RootCAs == nil || len(h.Certificates) != 1 || h.MinVersion != tls.VersionTLS13 {
		t.Fatalf("host %+v", h)
	}
}

func TestParseErrors(t *testing.T) {
	for _, cfg := range []map[string]string{
		{"tls.min_version": "2.0"},
		{"tls.ca_file": "/no/such/file"},
		{"tls.cert_file": "x"},
		{"tls.bogus": "1"},
		{"tls.insecure_skip_verify": "maybe"},
	} {
		if _, err := tlsconf.Parse(cfg); err == nil {
			t.Errorf("%v: no error", cfg)
		}
	}
	s, err := tlsconf.Parse(nil)
	if err != nil || s.Configured || s.Default().MinVersion != tls.VersionTLS12 {
		t.Fatalf("empty: %v %+v", err, s)
	}
}
