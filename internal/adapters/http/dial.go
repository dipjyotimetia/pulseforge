package httpadapter

import (
	"context"
	"fmt"
	"net"
	"net/http/httptrace"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dipjyotimetia/typhon/internal/netguard"
)

const (
	// dnsTTL is how long a resolved name is used before it is refreshed.
	dnsTTL = 5 * time.Second
	// dnsStale is how long past its TTL an answer is still served while
	// one background lookup refreshes it. Past that, callers wait for a
	// fresh answer (one lookup for all of them).
	dnsStale = 60 * time.Second
	// dnsRefreshTimeout bounds a background refresh.
	dnsRefreshTimeout = 10 * time.Second
)

// dnsCache holds resolved names. A hit is a sync.Map load and an atomic
// read: no lock, no copy. When an answer's TTL passes, the first request
// to see it starts one background refresh and every request keeps the old
// answer until it lands (stale-while-revalidate), so a TTL expiry under
// load is one lookup, not one per request in flight. A name never seen,
// or an answer far past its TTL, is resolved once for all its waiters.
type dnsCache struct {
	entries sync.Map // host -> *dnsEntry
	mu      sync.Mutex
	flights map[string]*dnsFlight
	// resolve looks a name up; tests replace it.
	resolve func(ctx context.Context, host string) ([]net.IPAddr, error)
}

// dnsEntry is one name's answer. ips is never modified once stored.
type dnsEntry struct {
	ips []net.IP
	// exp is the wall-clock expiry in Unix nanoseconds.
	exp        int64
	refreshing atomic.Bool
}

// dnsFlight is one lookup in progress that callers wait on.
type dnsFlight struct {
	done chan struct{}
	ips  []net.IP
	err  error
}

func (c *dnsCache) load(host string) *dnsEntry {
	if v, ok := c.entries.Load(host); ok {
		return v.(*dnsEntry)
	}
	return nil
}

// lookup resolves host. The returned slice is shared: callers must not
// modify it.
func (a *Adapter) lookup(ctx context.Context, host string) ([]net.IP, error) {
	if ip := net.ParseIP(host); ip != nil {
		return []net.IP{ip}, nil
	}
	c := &a.dns
	now := time.Now().UnixNano()
	if e := c.load(host); e != nil {
		if now < e.exp {
			return e.ips, nil
		}
		if now < e.exp+int64(dnsStale) {
			if e.refreshing.CompareAndSwap(false, true) {
				go c.refresh(host, e)
			}
			return e.ips, nil
		}
	}
	return c.wait(ctx, host)
}

// refresh resolves host in the background and replaces e. On failure the
// old answer stays until it is too stale, when callers resolve it again
// themselves and see the error.
func (c *dnsCache) refresh(host string, e *dnsEntry) {
	ctx, cancel := context.WithTimeout(context.Background(), dnsRefreshTimeout)
	defer cancel()
	if _, err := c.resolveShared(ctx, host); err != nil {
		e.refreshing.Store(false)
	}
}

// wait resolves host, joining a lookup already in progress, and reports
// it to the request's trace: the dialer gets IPs, so the transport never
// resolves and its trace never sees DNS.
func (c *dnsCache) wait(ctx context.Context, host string) ([]net.IP, error) {
	trace := httptrace.ContextClientTrace(ctx)
	if trace != nil && trace.DNSStart != nil {
		trace.DNSStart(httptrace.DNSStartInfo{Host: host})
	}
	ips, err := c.resolveShared(ctx, host)
	if trace != nil && trace.DNSDone != nil {
		addrs := make([]net.IPAddr, len(ips))
		for i, ip := range ips {
			addrs[i] = net.IPAddr{IP: ip}
		}
		trace.DNSDone(httptrace.DNSDoneInfo{Addrs: addrs, Err: err})
	}
	return ips, err
}

// resolveShared runs one lookup of host for every concurrent caller and
// stores its answer. A caller whose ctx ends stops waiting; the lookup
// goes on for the others.
func (c *dnsCache) resolveShared(ctx context.Context, host string) ([]net.IP, error) {
	c.mu.Lock()
	if c.flights == nil {
		c.flights = map[string]*dnsFlight{}
	}
	f := c.flights[host]
	if f == nil {
		f = &dnsFlight{done: make(chan struct{})}
		c.flights[host] = f
		go c.fly(host, f)
	}
	c.mu.Unlock()
	select {
	case <-f.done:
		return f.ips, f.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *dnsCache) fly(host string, f *dnsFlight) {
	defer func() {
		c.mu.Lock()
		delete(c.flights, host)
		c.mu.Unlock()
		close(f.done)
	}()
	ctx, cancel := context.WithTimeout(context.Background(), dnsRefreshTimeout)
	defer cancel()
	resolve := c.resolve
	if resolve == nil {
		resolve = net.DefaultResolver.LookupIPAddr
	}
	addrs, err := resolve(ctx, host)
	if err != nil {
		f.err = err
		return
	}
	ips := make([]net.IP, 0, len(addrs))
	for _, ad := range addrs {
		if ad.IP != nil {
			ips = append(ips, ad.IP)
		}
	}
	if len(ips) == 0 {
		f.err = fmt.Errorf("no addresses for %s", host)
		return
	}
	f.ips = ips
	c.entries.Store(host, &dnsEntry{ips: ips, exp: time.Now().Add(dnsTTL).UnixNano()})
}

// localAddrs rotates outgoing connections over a list of source IPs
// (adapters.http.localAddrs), so one generator can hold more connections
// to one target than a single source address has ephemeral ports.
type localAddrs struct {
	v4, v6 []net.IP
	next   atomic.Uint64
}

// pick is the next source address of the target's family, or nil to let
// the kernel choose.
func (l *localAddrs) pick(target net.IP) *net.TCPAddr {
	if l == nil {
		return nil
	}
	list := l.v6
	if target.To4() != nil {
		list = l.v4
	}
	if len(list) == 0 {
		return nil
	}
	return &net.TCPAddr{IP: list[(l.next.Add(1)-1)%uint64(len(list))]}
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
	var last error
	for _, ip := range ips {
		netw, ok := ipNetwork(network, ip)
		if !ok {
			continue
		}
		d := net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
		if la := pol.local.pick(ip); la != nil {
			d.LocalAddr = la
			d.Control = bindNoPort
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
