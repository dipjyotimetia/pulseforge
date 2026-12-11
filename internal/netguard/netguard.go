// Package netguard dials targets only after checking the addresses their
// names resolve to, so an allowlisted hostname cannot be pointed at a
// cloud metadata service or another link-local address through DNS.
package netguard

import (
	"context"
	"errors"
	"fmt"
	"net"
)

// metadataAddrs are cloud instance metadata addresses that are not
// link-local: AWS over IPv6 and Alibaba Cloud.
var metadataAddrs = []net.IP{
	net.ParseIP("fd00:ec2::254"),
	net.ParseIP("100.100.100.200"),
}

// nat64 is the well-known NAT64 prefix 64:ff9b::/96. An address inside it
// reaches the IPv4 address in its last four bytes.
var nat64 = &net.IPNet{IP: net.ParseIP("64:ff9b::"), Mask: net.CIDRMask(96, 128)}

// IsMetadata reports whether ip is a cloud metadata address, including
// 169.254.169.254 and its NAT64 and IPv4-mapped forms.
func IsMetadata(ip net.IP) bool {
	if ip == nil {
		return false
	}
	if v4 := embeddedV4(ip); v4 != nil {
		ip = v4
	}
	if ip.Equal(net.IPv4(169, 254, 169, 254)) {
		return true
	}
	for _, m := range metadataAddrs {
		if ip.Equal(m) {
			return true
		}
	}
	return false
}

// embeddedV4 returns the IPv4 address an IPv4-mapped or NAT64 address
// carries, or nil.
func embeddedV4(ip net.IP) net.IP {
	if v4 := ip.To4(); v4 != nil {
		return v4
	}
	if len(ip) == net.IPv6len && nat64.Contains(ip) {
		return net.IPv4(ip[12], ip[13], ip[14], ip[15]).To4()
	}
	return nil
}

// Check reports an error for an address a load generator must not reach:
// link-local (including 169.254.169.254, the cloud metadata service),
// unspecified, multicast, and the AWS IPv6 metadata address.
func Check(ip net.IP) error {
	if ip != nil {
		if v4 := embeddedV4(ip); v4 != nil && !ip.Equal(v4) {
			if err := Check(v4); err != nil {
				return err
			}
		}
	}
	switch {
	case ip == nil:
		return errors.New("netguard: no address")
	case ip.IsLinkLocalUnicast(), ip.IsLinkLocalMulticast():
		return fmt.Errorf("netguard: link-local address %s blocked", ip)
	case ip.IsUnspecified():
		return fmt.Errorf("netguard: unspecified address %s blocked", ip)
	case ip.IsMulticast():
		return fmt.Errorf("netguard: multicast address %s blocked", ip)
	case IsMetadata(ip):
		return fmt.Errorf("netguard: metadata address %s blocked", ip)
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
