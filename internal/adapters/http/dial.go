package httpadapter

import (
	"context"
	"fmt"
	"net"
	"net/http/httptrace"
	"time"

	"github.com/dipjyotimetia/pulseforge/internal/netguard"
)

const dnsTTL = 5 * time.Second

func (a *Adapter) lookup(ctx context.Context, host string) ([]net.IP, error) {
	if ip := net.ParseIP(host); ip != nil {
		return []net.IP{ip}, nil
	}
	now := time.Now()
	a.dnsMu.Lock()
	if a.dns != nil {
		if e, ok := a.dns[host]; ok && now.Before(e.exp) {
			ips := append([]net.IP(nil), e.ips...)
			a.dnsMu.Unlock()
			return ips, nil
		}
	}
	a.dnsMu.Unlock()

	// The dialer below gets IPs, so the transport never resolves and its
	// trace never sees DNS: report this lookup to the request's trace.
	trace := httptrace.ContextClientTrace(ctx)
	if trace != nil && trace.DNSStart != nil {
		trace.DNSStart(httptrace.DNSStartInfo{Host: host})
	}
	addrs, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if trace != nil && trace.DNSDone != nil {
		trace.DNSDone(httptrace.DNSDoneInfo{Addrs: addrs, Err: err})
	}
	if err != nil {
		return nil, err
	}
	ips := make([]net.IP, 0, len(addrs))
	for _, ad := range addrs {
		if ad.IP != nil {
			ips = append(ips, ad.IP)
		}
	}
	if len(ips) == 0 {
		return nil, fmt.Errorf("no addresses for %s", host)
	}
	a.dnsMu.Lock()
	if a.dns == nil {
		a.dns = make(map[string]dnsEntry)
	}
	a.dns[host] = dnsEntry{ips: append([]net.IP(nil), ips...), exp: time.Now().Add(dnsTTL)}
	a.dnsMu.Unlock()
	return ips, nil
}

func (a *Adapter) dialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	host = netguard.Host(host)
	ips, err := a.lookup(ctx, host)
	if err != nil {
		return nil, err
	}
	pol := a.policy()
	for _, ip := range ips {
		if err := pol.vet(host, ip); err != nil {
			return nil, err
		}
	}
	d := net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
	var last error
	for _, ip := range ips {
		netw, ok := ipNetwork(network, ip)
		if !ok {
			continue
		}
		c, err := d.DialContext(ctx, netw, net.JoinHostPort(ip.String(), port))
		if err == nil {
			return c, nil
		}
		last = err
	}
	if last == nil {
		last = fmt.Errorf("no suitable address for %s", host)
	}
	return nil, last
}

func ipNetwork(network string, ip net.IP) (string, bool) {
	v4 := ip.To4() != nil
	switch {
	case network == "tcp4" && !v4, network == "tcp6" && v4:
		return "", false
	case v4:
		return "tcp4", true
	default:
		return "tcp6", true
	}
}
