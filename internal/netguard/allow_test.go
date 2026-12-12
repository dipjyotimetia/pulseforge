package netguard

import (
	"errors"
	"net"
	"testing"
)

func TestHost(t *testing.T) {
	for in, want := range map[string]string{
		" Example.COM. ":  "example.com",
		"[::0001]":        "::1",
		"::ffff:10.0.0.1": "10.0.0.1",
		"[fe80::1]":       "fe80::1",
		"":                "",
	} {
		if got := Host(in); got != want {
			t.Errorf("Host(%q) = %q, want %q", in, got, want)
		}
	}
}

// The adapters' copies disagreed: the HTTP one kept the trailing dot of a
// name given with a port and did not canonicalise addresses.
func TestParseAllowlist(t *testing.T) {
	a := ParseAllowlist(" Example.com.:443, [::0001]:80 ,10.0.0.1,,api.test")
	for _, h := range []string{"example.com", "EXAMPLE.com.", "::1", "[::1]", "10.0.0.1", "api.test"} {
		if !a.Allows(h) {
			t.Errorf("%q not allowed by %v", h, a)
		}
	}
	if a.Allows("other.test") || len(a) != 4 {
		t.Fatalf("allowlist %v", a)
	}
}

func TestVetHost(t *testing.T) {
	a := ParseAllowlist("api.test,169.254.1.1,fe80::1,10.0.0.1,0.0.0.0")
	tests := []struct {
		host string
		lab  bool
		ok   bool
	}{
		{host: "api.test", ok: true},
		{host: "API.test.", ok: true},
		{host: "other.test"},
		{host: "localhost", ok: true},
		{host: "127.0.0.1", ok: true},
		{host: "::1", ok: true},
		{host: "10.0.0.1", ok: true},
		{host: "10.0.0.2"},
		{host: "169.254.1.1"},
		{host: "169.254.1.1", lab: true, ok: true},
		{host: "fe80::1", lab: true, ok: true},
		{host: "169.254.169.254", lab: true},
		{host: "0.0.0.0", lab: true},
	}
	for _, tt := range tests {
		err := a.VetHost(tt.host, tt.lab)
		if (err == nil) != tt.ok {
			t.Errorf("VetHost(%q, lab=%v) = %v, want ok=%v", tt.host, tt.lab, err, tt.ok)
		}
		if err != nil && !errors.Is(err, ErrBlocked) {
			t.Errorf("VetHost(%q) = %v, not ErrBlocked", tt.host, err)
		}
	}
}

func TestCheckIsBlocked(t *testing.T) {
	for _, ip := range []net.IP{nil, net.ParseIP("169.254.169.254"), net.ParseIP("64:ff9b::a9fe:a9fe"), net.ParseIP("224.0.0.1")} {
		if err := Check(ip); !errors.Is(err, ErrBlocked) {
			t.Errorf("Check(%v) = %v, not ErrBlocked", ip, err)
		}
	}
}

func TestLab(t *testing.T) {
	for v, want := range map[string]bool{"true": true, " TRUE ": true, "1": true, "t": true, "y": true, "yes": true, "": false, "false": false, "0": false, "on": false} {
		if got := Lab(map[string]string{"lab": v}); got != want {
			t.Errorf("Lab(%q) = %v, want %v", v, got, want)
		}
	}
	if Lab(nil) {
		t.Fatal("Lab(nil) = true")
	}
}
