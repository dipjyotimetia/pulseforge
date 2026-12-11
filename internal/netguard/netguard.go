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

// metadataV6 is the AWS IPv6 instance metadata address, which is not
// link-local.
var metadataV6 = net.ParseIP("fd00:ec2::254")

// Check reports an error for an address a load generator must not reach:
// link-local (including 169.254.169.254, the cloud metadata service),
// unspecified, multicast, and the AWS IPv6 metadata address.
func Check(ip net.IP) error {
	switch {
	case ip == nil:
		return errors.New("netguard: no address")
	case ip.IsLinkLocalUnicast(), ip.IsLinkLocalMulticast():
		return fmt.Errorf("netguard: link-local address %s blocked", ip)
	case ip.IsUnspecified():
		return fmt.Errorf("netguard: unspecified address %s blocked", ip)
	case ip.IsMulticast():
		return fmt.Errorf("netguard: multicast address %s blocked", ip)
	case ip.Equal(metadataV6):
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
