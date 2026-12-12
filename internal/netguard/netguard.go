// Package netguard dials targets only after checking the addresses their
// names resolve to, so an allowlisted hostname cannot be pointed at a
// cloud metadata service or another link-local address through DNS.
package netguard

import (
	"context"
	"fmt"
	"net"
	"slices"
)

// metadataAddrs are cloud instance metadata addresses that are not
// link-local: AWS over IPv6 and Alibaba Cloud.
var metadataAddrs = []net.IP{
	net.ParseIP("fd00:ec2::254"),
	net.ParseIP("100.100.100.200"),
}

// IPv6 ranges that carry an IPv4 address a packet can end up at.
var (
	// nat64 is the well-known NAT64 prefix 64:ff9b::/96 (RFC 6052).
	nat64 = mustCIDR("64:ff9b::/96")
	// nat64Local is the local-use NAT64 prefix 64:ff9b:1::/48 (RFC 8215).
	nat64Local = mustCIDR("64:ff9b:1::/48")
	// sixToFour is 2002::/16 (RFC 3056): bytes 2..5 are the IPv4 address.
	sixToFour = mustCIDR("2002::/16")
	// teredo is 2001::/32 (RFC 4380): bytes 12..15 are the client's IPv4
	// address with every bit flipped.
	teredo = mustCIDR("2001::/32")
	// v4Compat is the deprecated IPv4-compatible range ::a.b.c.d (::/96).
	v4Compat = mustCIDR("::/96")
)

func mustCIDR(s string) *net.IPNet {
	_, n, err := net.ParseCIDR(s)
	if err != nil {
		panic(err)
	}
	return n
}

// IsMetadata reports whether ip is a cloud metadata address, including
// 169.254.169.254 and the IPv6 forms that embed it.
func IsMetadata(ip net.IP) bool {
	if ip == nil {
		return false
	}
	if slices.ContainsFunc(embeddedV4s(ip), isMetadataExact) {
		return true
	}
	return isMetadataExact(ip)
}

func isMetadataExact(ip net.IP) bool {
	if ip.Equal(net.IPv4(169, 254, 169, 254)) {
		return true
	}
	return slices.ContainsFunc(metadataAddrs, ip.Equal)
}

// embeddedV4s returns every IPv4 address ip may lead to: an IPv4 address
// itself, an IPv4-mapped (::ffff:a.b.c.d) or IPv4-compatible (::a.b.c.d)
// address, NAT64 (64:ff9b::/96 and the local-use 64:ff9b:1::/48, whose
// address sits in the /48, /56, /64 or /96 position depending on the
// operator's prefix length), 6to4 (2002::/16) and Teredo (2001::/32).
func embeddedV4s(ip net.IP) []net.IP {
	if v4 := ip.To4(); v4 != nil {
		return []net.IP{v4}
	}
	if len(ip) != net.IPv6len {
		return nil
	}
	v4 := func(a, b, c, d byte) net.IP { return net.IPv4(a, b, c, d).To4() }
	var out []net.IP
	switch {
	case v4Compat.Contains(ip):
		// :: and ::1 are the unspecified and loopback addresses, not
		// IPv4-compatible ones; Check handles them as IPv6.
		if !ip.Equal(net.IPv6unspecified) && !ip.Equal(net.IPv6loopback) {
			out = append(out, v4(ip[12], ip[13], ip[14], ip[15]))
		}
	case nat64.Contains(ip):
		out = append(out, v4(ip[12], ip[13], ip[14], ip[15]))
	case nat64Local.Contains(ip):
		// RFC 8215 lets the operator pick a longer prefix inside the /48;
		// RFC 6052 then places the IPv4 address by prefix length, skipping
		// byte 8 (the "u" octet): /48 in bytes 6,7,9,10; /56 in 7,9,10,11;
		// /64 in 9..12; /96 in 12..15. Any of them may be in use.
		out = append(out,
			v4(ip[6], ip[7], ip[9], ip[10]),
			v4(ip[7], ip[9], ip[10], ip[11]),
			v4(ip[9], ip[10], ip[11], ip[12]),
			v4(ip[12], ip[13], ip[14], ip[15]))
	case sixToFour.Contains(ip):
		out = append(out, v4(ip[2], ip[3], ip[4], ip[5]))
	case teredo.Contains(ip):
		out = append(out, v4(ip[4], ip[5], ip[6], ip[7]), v4(^ip[12], ^ip[13], ^ip[14], ^ip[15]))
	}
	return out
}

// Check reports an error for an address a load generator must not reach:
// link-local (including 169.254.169.254, the cloud metadata service),
// unspecified, multicast, and the AWS IPv6 metadata address. An IPv6
// address that embeds an IPv4 address (IPv4-mapped or -compatible, NAT64,
// 6to4, Teredo) is refused when the embedded address would be. Every
// refusal matches ErrBlocked.
func Check(ip net.IP) error {
	if ip != nil && ip.To4() == nil {
		// 0.0.0.0 is what an unused embedding position reads as (the
		// NAT64 local-use layouts overlap), so only the addresses
		// that lead somewhere count here.
		for _, v4 := range embeddedV4s(ip) {
			if v4.IsUnspecified() {
				continue
			}
			if err := Check(v4); err != nil {
				return fmt.Errorf("%w (embedded in %s)", err, ip)
			}
		}
	}
	switch {
	case ip == nil:
		return Blocked("netguard: no address")
	case ip.IsLinkLocalUnicast(), ip.IsLinkLocalMulticast():
		return Blocked(fmt.Sprintf("netguard: link-local address %s blocked", ip))
	case ip.IsUnspecified():
		return Blocked(fmt.Sprintf("netguard: unspecified address %s blocked", ip))
	case ip.IsMulticast():
		return Blocked(fmt.Sprintf("netguard: multicast address %s blocked", ip))
	case IsMetadata(ip):
		return Blocked(fmt.Sprintf("netguard: metadata address %s blocked", ip))
	}
	return nil
}

// Resolver looks up a host's addresses. Tests replace it.
type Resolver func(ctx context.Context, host string) ([]net.IP, error)

func defaultResolve(ctx context.Context, host string) ([]net.IP, error) {
	if ip := net.ParseIP(host); ip != nil {
		return []net.IP{ip}, nil
	}
	addrs, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, err
	}
	ips := make([]net.IP, 0, len(addrs))
	for _, a := range addrs {
		ips = append(ips, a.IP)
	}
	return ips, nil
}

// Dialer resolves the host, refuses the whole name if any address fails
// Check (so DNS rebinding between check and dial cannot pick a bad one),
// then dials the vetted addresses in order.
type Dialer struct {
	Resolve Resolver
	Net     net.Dialer
}

// DialContext is a net.Dialer.DialContext replacement for http.Transport
// and grpc.WithContextDialer.
func (d *Dialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	resolve := d.Resolve
	if resolve == nil {
		resolve = defaultResolve
	}
	ips, err := resolve(ctx, host)
	if err != nil {
		return nil, err
	}
	if len(ips) == 0 {
		return nil, fmt.Errorf("netguard: no addresses for %s", host)
	}
	for _, ip := range ips {
		if err := Check(ip); err != nil {
			return nil, err
		}
	}
	var last error
	for _, ip := range ips {
		c, err := d.Net.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
		if err == nil {
			return c, nil
		}
		last = err
	}
	return nil, last
}
