// Package tlsconf builds client TLS settings for adapters from flat
// Prepare config keys, so every protocol reads the same "tls" block:
//
//	tls.insecure_skip_verify  true|false
//	tls.ca_file               PEM bundle that replaces the system roots
//	tls.cert_file, tls.key_file  client certificate for mutual TLS
//	tls.server_name           name to verify (and send as SNI)
//	tls.min_version           1.0, 1.1, 1.2 (default) or 1.3
//
// Any key may also be set for one host as tls.hosts.<host>.<key>; unset
// keys fall back to the adapter-wide value.
package tlsconf

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
)

// Prefix is the config key prefix of the TLS block.
const Prefix = "tls."

const hostsPrefix = Prefix + "hosts."

// Keys are the settings a TLS block accepts.
var Keys = []string{"insecure_skip_verify", "ca_file", "cert_file", "key_file", "server_name", "min_version"}

// Options is one TLS block.
type Options struct {
	InsecureSkipVerify *bool
	CAFile             string
	CertFile           string
	KeyFile            string
	ServerName         string
	MinVersion         string
}

// over returns o with every unset field taken from base.
func (o Options) over(base Options) Options {
	if o.InsecureSkipVerify == nil {
		o.InsecureSkipVerify = base.InsecureSkipVerify
	}
	if o.CAFile == "" {
		o.CAFile = base.CAFile
	}
	if o.CertFile == "" && o.KeyFile == "" {
		o.CertFile, o.KeyFile = base.CertFile, base.KeyFile
	}
	if o.ServerName == "" {
		o.ServerName = base.ServerName
	}
	if o.MinVersion == "" {
		o.MinVersion = base.MinVersion
	}
	return o
}

// Set is an adapter's TLS settings: a default and per-host overrides.
type Set struct {
	// Configured reports whether the config set any tls key.
	Configured bool
	def        *tls.Config
	hosts      map[string]*tls.Config
}

// Parse reads the tls block from config. With no tls keys it returns the
// defaults: system roots, TLS 1.2 minimum.
func Parse(config map[string]string) (*Set, error) {
	var base Options
	perHost := map[string]*Options{}
	configured := false
	keys := make([]string, 0, len(config))
	for k := range config {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		if !strings.HasPrefix(k, Prefix) {
			continue
		}
		v := strings.TrimSpace(config[k])
		configured = true
		if strings.HasPrefix(k, hostsPrefix) {
			rest := k[len(hostsPrefix):]
			i := strings.LastIndex(rest, ".")
			if i <= 0 {
				return nil, fmt.Errorf("tls: %s: want tls.hosts.<host>.<setting>", k)
			}
			host := normHost(rest[:i])
			o := perHost[host]
			if o == nil {
				o = &Options{}
				perHost[host] = o
			}
			if err := o.set(rest[i+1:], v); err != nil {
				return nil, fmt.Errorf("tls: %s: %w", k, err)
			}
			continue
		}
		if err := base.set(k[len(Prefix):], v); err != nil {
			return nil, fmt.Errorf("tls: %s: %w", k, err)
		}
	}
	def, err := Build(base)
	if err != nil {
		return nil, err
	}
	s := &Set{Configured: configured, def: def, hosts: map[string]*tls.Config{}}
	for host, o := range perHost {
		cfg, err := Build(o.over(base))
		if err != nil {
			return nil, fmt.Errorf("tls host %s: %w", host, err)
		}
		s.hosts[host] = cfg
	}
	return s, nil
}

func (o *Options) set(key, v string) error {
	switch key {
	case "insecure_skip_verify":
		b, err := parseBool(v)
		if err != nil {
			return err
		}
		o.InsecureSkipVerify = &b
	case "ca_file":
		o.CAFile = v
	case "cert_file":
		o.CertFile = v
	case "key_file":
		o.KeyFile = v
	case "server_name":
		o.ServerName = v
	case "min_version":
		if _, err := version(v); err != nil {
			return err
		}
		o.MinVersion = v
	default:
		return fmt.Errorf("unknown setting %q", key)
	}
	return nil
}

func parseBool(v string) (bool, error) {
	switch strings.ToLower(v) {
	case "1", "t", "true", "y", "yes":
		return true, nil
	case "", "0", "f", "false", "n", "no":
		return false, nil
	}
	return false, fmt.Errorf("invalid boolean %q", v)
}

func version(v string) (uint16, error) {
	switch strings.TrimPrefix(strings.ToLower(strings.TrimSpace(v)), "tls") {
	case "", "1.2", "12":
		return tls.VersionTLS12, nil
	case "1.3", "13":
		return tls.VersionTLS13, nil
	case "1.1", "11":
		return tls.VersionTLS11, nil
	case "1.0", "10":
		return tls.VersionTLS10, nil
	}
	return 0, fmt.Errorf("min_version %q: want 1.0, 1.1, 1.2 or 1.3", v)
}

// Build turns one block into a client tls.Config. Files are read now, so a
// missing or malformed file fails Prepare rather than the first request.
func Build(o Options) (*tls.Config, error) {
	minV, err := version(o.MinVersion)
	if err != nil {
		return nil, err
	}
	cfg := &tls.Config{MinVersion: minV, ServerName: o.ServerName}
	if o.InsecureSkipVerify != nil && *o.InsecureSkipVerify {
		cfg.InsecureSkipVerify = true
	}
	if o.CAFile != "" {
		pem, err := os.ReadFile(o.CAFile)
		if err != nil {
			return nil, fmt.Errorf("ca_file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("ca_file %s: no PEM certificates", o.CAFile)
		}
		cfg.RootCAs = pool
	}
	switch {
	case o.CertFile != "" && o.KeyFile != "":
		cert, err := tls.LoadX509KeyPair(o.CertFile, o.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("client certificate: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	case o.CertFile != "" || o.KeyFile != "":
		return nil, errors.New("cert_file and key_file must be set together")
	}
	return cfg, nil
}

// For returns a copy of the TLS config for host (a name or IP, without a
// port). Callers may change the copy, e.g. its NextProtos.
func (s *Set) For(host string) *tls.Config {
	if s == nil {
		return &tls.Config{MinVersion: tls.VersionTLS12}
	}
	if c, ok := s.hosts[normHost(host)]; ok {
		return c.Clone()
	}
	return s.def.Clone()
}

// Default returns a copy of the adapter-wide TLS config.
func (s *Set) Default() *tls.Config { return s.For("") }

// HasHostOverrides reports whether any host has its own settings.
func (s *Set) HasHostOverrides() bool { return s != nil && len(s.hosts) > 0 }

// HostOverride reports whether host has its own settings.
func (s *Set) HostOverride(host string) bool {
	if s == nil {
		return false
	}
	_, ok := s.hosts[normHost(host)]
	return ok
}

func normHost(h string) string {
	h = strings.ToLower(strings.TrimSpace(h))
	h = strings.TrimSuffix(strings.Trim(h, "[]"), ".")
	return h
}

// Enabled reads a boolean adapter option such as "tls" or "http2": a
// missing key returns def.
func Enabled(config map[string]string, key string, def bool) (bool, error) {
	v, ok := config[key]
	if !ok || strings.TrimSpace(v) == "" {
		return def, nil
	}
	b, err := parseBool(strings.TrimSpace(v))
	if err != nil {
		return false, fmt.Errorf("%s: %w", key, err)
	}
	return b, nil
}
