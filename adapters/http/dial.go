package httpadapter

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http/httptrace"
	"sync"
	"time"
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
	host = normHost(host)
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
	switch network {
	case "tcp4", "tcp":
		if network == "tcp4" && !v4 {
			return "", false
		}
		if v4 {
			return "tcp4", true
		}
		if network == "tcp4" {
			return "", false
		}
		return "tcp6", true
	case "tcp6":
		if v4 {
			return "", false
		}
		return "tcp6", true
	default:
		if v4 {
			return "tcp4", true
		}
		return "tcp6", true
	}
}

type phaseTrace struct {
	mu                  sync.Mutex
	now                 func() int64
	dnsStart, dnsDone   int64
	connStart, connDone int64
	tlsStart, tlsDone   int64
	getConn, gotConn    int64
	reused              bool
	wrote, first        int64
}

func (p *phaseTrace) stamp() int64 {
	if p != nil && p.now != nil {
		return p.now()
	}
	return time.Now().UnixNano()
}

func (p *phaseTrace) trace() *httptrace.ClientTrace {
	return &httptrace.ClientTrace{
		DNSStart:          func(httptrace.DNSStartInfo) { p.mark(&p.dnsStart) },
		DNSDone:           func(httptrace.DNSDoneInfo) { p.mark(&p.dnsDone) },
		ConnectStart:      func(string, string) { p.mark(&p.connStart) },
		ConnectDone:       func(string, string, error) { p.mark(&p.connDone) },
		TLSHandshakeStart: func() { p.mark(&p.tlsStart) },
		TLSHandshakeDone:  func(tls.ConnectionState, error) { p.mark(&p.tlsDone) },
		GetConn:           func(string) { p.mark(&p.getConn) },
		GotConn: func(info httptrace.GotConnInfo) {
			p.mu.Lock()
			if p.gotConn == 0 {
				p.gotConn = p.stamp()
			}
			p.reused = info.Reused
			p.mu.Unlock()
		},
		WroteRequest:         func(httptrace.WroteRequestInfo) { p.mark(&p.wrote) },
		GotFirstResponseByte: func() { p.mark(&p.first) },
	}
}

func (p *phaseTrace) mark(slot *int64) {
	p.mu.Lock()
	if *slot == 0 {
		*slot = p.stamp()
	}
	p.mu.Unlock()
}

func (p *phaseTrace) phases(done int64) map[string]int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := emptyPhases()
	out["dns"] = span(p.dnsStart, p.dnsDone)
	out["connect"] = span(p.connStart, p.connDone)
	out["tls"] = span(p.tlsStart, p.tlsDone)
	if p.reused {
		out["pool_wait"] = span(p.getConn, p.gotConn)
	} else if p.dnsStart > 0 {
		out["pool_wait"] = span(p.getConn, p.dnsStart)
	} else if p.connStart > 0 {
		out["pool_wait"] = span(p.getConn, p.connStart)
	} else {
		out["pool_wait"] = span(p.getConn, p.gotConn)
	}
	out["ttfb"] = span(p.wrote, p.first)
	if p.first > 0 {
		out["transfer"] = span(p.first, done)
	}
	return out
}

func span(start, end int64) int64 {
	if start == 0 || end == 0 || end < start {
		return 0
	}
	return end - start
}
