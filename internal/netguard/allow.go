package netguard

import (
	"errors"
	"net"
	"strings"
)

// ErrBlocked matches (errors.Is) every refusal from this package: an
// address Check refuses, a host not on an Allowlist.
var ErrBlocked = errors.New("netguard: blocked")

type blockedError struct{ msg string }

func (e *blockedError) Error() string        { return e.msg }
func (e *blockedError) Is(target error) bool { return target == ErrBlocked }

// Blocked returns a refusal with message msg that matches ErrBlocked.
func Blocked(msg string) error { return &blockedError{msg: msg} }

// Host is host in the form allow-lists are keyed by: no surrounding space,
// brackets or trailing dot, a name lower-cased, an address in its canonical
// form (so ::0001 and ::1 are one host).
func Host(host string) string {
	host = strings.TrimSpace(host)
	host = strings.Trim(host, "[]")
	host = strings.TrimSuffix(host, ".")
	if ip := net.ParseIP(host); ip != nil {
		return ip.String()
	}
	return strings.ToLower(host)
}

// Allowlist is the set of hosts a run may reach, keyed by Host.
type Allowlist map[string]struct{}

// ParseAllowlist reads an adapter's allow_hosts option: comma-separated
// hosts, each optionally with a port, which is dropped.
func ParseAllowlist(csv string) Allowlist {
	a := Allowlist{}
	for part := range strings.SplitSeq(csv, ",") {
		part = strings.TrimSpace(part)
		if h, _, err := net.SplitHostPort(part); err == nil {
			part = h
		}
		if h := Host(part); h != "" {
			a[h] = struct{}{}
		}
	}
	return a
}

// Allows reports whether host is on the list.
func (a Allowlist) Allows(host string) bool {
	_, ok := a[Host(host)]
	return ok
}

// VetAddr checks ip, an address host names or resolves to. Check's
// refusals stand, except that a lab run may reach a link-local or metadata
// address whose host it allowlisted (never an unspecified or multicast
// one).
func (a Allowlist) VetAddr(host string, ip net.IP, lab bool) error {
	err := Check(ip)
	if err == nil {
		return nil
	}
	if lab && ip != nil && !ip.IsUnspecified() && !ip.IsMulticast() && a.Allows(host) {
		return nil
	}
	return err
}

// VetHost checks a target host before it is dialled: localhost and
// loopback addresses always pass, an address must pass VetAddr, and every
// other host must be on the list. A name's resolved addresses are checked
// at dial time (Dialer, or VetAddr per address).
func (a Allowlist) VetHost(host string, lab bool) error {
	host = Host(host)
	if host == "localhost" {
		return nil
	}
	if ip := net.ParseIP(host); ip != nil {
		if ip.IsLoopback() {
			return nil
		}
		if err := a.VetAddr(host, ip, lab); err != nil {
			return err
		}
	}
	if !a.Allows(host) {
		return Blocked("host not allowlisted")
	}
	return nil
}

// Lab reads an adapter's lab option, which lets a run reach allowlisted
// link-local and metadata addresses: 1, t, true, y or yes, in any case,
// turn it on.
func Lab(config map[string]string) bool {
	switch strings.ToLower(strings.TrimSpace(config["lab"])) {
	case "1", "t", "true", "y", "yes":
		return true
	default:
		return false
	}
}
