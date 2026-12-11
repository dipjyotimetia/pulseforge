// Package httpobs turns net/http/httptrace hooks into the canonical
// k6-aligned request phases (engine/opmeta.Phases), for the http adapter and
// the websocket adapter's HTTP upgrade.
package httpobs

import (
	"crypto/tls"
	"net/http/httptrace"
	"sync"
	"time"
)

// Canonical phase names (engine/opmeta.Phases), k6-aligned. Kept as
// literals so adapters do not depend on the engine's constant block.
const (
	PhaseBlocked   = "blocked"
	PhaseDNS       = "dns"
	PhaseConnect   = "connect"
	PhaseTLS       = "tls"
	PhaseSending   = "sending"
	PhaseWaiting   = "waiting"
	PhaseReceiving = "receiving"
)

// traceState is where a request's trace stands, so that hooks firing outside
// the window they belong to (a background dial that lost the race to an idle
// connection) are not charged to the request.
type traceState uint8

const (
	stIdle      traceState = iota // before GetConn, or after a hop's first response byte
	stAwaiting                    // GetConn seen, no connection yet
	stConnected                   // GotConn seen, no response byte yet
)

// hop is one request on the wire: the original request or a redirect.
type hop struct {
	getConn, gotConn int64
	reused           bool
	// setup is the first DNS, connect or TLS event after GetConn: where
	// blocked ends for a new connection.
	setup int64
	// preDNS is lookups made before the hop asked for a connection (the
	// http adapter resolves and vets the target while authorizing it).
	// dns is lookups made while acquiring the connection (a transport
	// that resolves itself, or a proxy's name).
	preDNS, dns         []ival
	connStart, connDone int64 // first connect start, last connect done
	connOpen            int
	tlsStart, tlsDone   int64
	wrote, first        int64
	// end closes an intermediate hop's receiving phase: the first event
	// of the next hop (its authorization lookup or its GetConn).
	end int64
}

// Trace turns httptrace hooks into the canonical phases of one op. Phases
// are summed over redirect hops; see Phases. Hooks may fire from several
// goroutines.
type Trace struct {
	mu    sync.Mutex
	now   func() int64
	state traceState
	hops  []hop
	// DNS lookups are nested (the adapter's own report wraps the
	// resolver's), so only the outermost pair is timed.
	dnsDepth  int
	dnsStart  int64
	dnsInHop  bool   // the open lookup belongs to the current hop
	dnsIdle   []ival // lookups made outside a hop; the next hop takes them
	firstByte int64  // first response byte of the op (any hop)
}

// New returns a Trace that stamps hooks with now (monotonic nanoseconds; a
// nil now uses wall-clock nanoseconds).
func New(now func() int64) *Trace { return &Trace{now: now} }

func (p *Trace) stamp() int64 {
	if p != nil && p.now != nil {
		return p.now()
	}
	return time.Now().UnixNano()
}

// ClientTrace returns the hooks to install with httptrace.WithClientTrace.
func (p *Trace) ClientTrace() *httptrace.ClientTrace {
	return &httptrace.ClientTrace{
		DNSStart:             func(httptrace.DNSStartInfo) { p.event(p.onDNSStart) },
		DNSDone:              func(httptrace.DNSDoneInfo) { p.event(p.onDNSDone) },
		ConnectStart:         func(string, string) { p.event(p.onConnectStart) },
		ConnectDone:          func(string, string, error) { p.event(p.onConnectDone) },
		TLSHandshakeStart:    func() { p.event(p.onTLSStart) },
		TLSHandshakeDone:     func(tls.ConnectionState, error) { p.event(p.onTLSDone) },
		GetConn:              func(string) { p.event(p.onGetConn) },
		GotConn:              func(info httptrace.GotConnInfo) { p.event(func(now int64) { p.onGotConn(now, info.Reused) }) },
		WroteRequest:         func(httptrace.WroteRequestInfo) { p.event(p.onWrote) },
		GotFirstResponseByte: func() { p.event(p.onFirstByte) },
	}
}

func (p *Trace) event(f func(now int64)) {
	now := p.stamp()
	p.mu.Lock()
	f(now)
	p.mu.Unlock()
}

// cur returns the current hop, or nil before the first GetConn.
func (p *Trace) cur() *hop {
	if len(p.hops) == 0 {
		return nil
	}
	return &p.hops[len(p.hops)-1]
}

// closeHop ends the previous hop's receiving phase at now, once.
func (p *Trace) closeHop(now int64) {
	if h := p.cur(); h != nil && h.first > 0 && h.end == 0 {
		h.end = now
	}
}

func (p *Trace) onDNSStart(now int64) {
	switch p.state {
	case stConnected:
		return // a background dial; not this request's time
	case stIdle:
		p.closeHop(now)
	}
	p.dnsDepth++
	if p.dnsDepth > 1 {
		return
	}
	p.dnsStart = now
	p.dnsInHop = p.state == stAwaiting
	if h := p.cur(); p.dnsInHop && h.setup == 0 {
		h.setup = now
	}
}

func (p *Trace) onDNSDone(now int64) {
	if p.dnsDepth == 0 {
		return
	}
	p.dnsDepth--
	if p.dnsDepth > 0 {
		return
	}
	d := ival{p.dnsStart, now}
	if h := p.cur(); p.dnsInHop && h != nil {
		h.dns = append(h.dns, d)
	} else {
		p.dnsIdle = append(p.dnsIdle, d)
	}
	p.dnsStart = 0
}

func (p *Trace) onConnectStart(now int64) {
	h := p.cur()
	if p.state != stAwaiting || h == nil {
		return
	}
	if h.setup == 0 {
		h.setup = now
	}
	if h.connStart == 0 {
		h.connStart = now
	}
	h.connOpen++
}

func (p *Trace) onConnectDone(now int64) {
	h := p.cur()
	if p.state != stAwaiting || h == nil || h.connOpen == 0 {
		return
	}
	h.connOpen--
	h.connDone = now
}

func (p *Trace) onTLSStart(now int64) {
	h := p.cur()
	if p.state != stAwaiting || h == nil || h.tlsStart != 0 {
		return
	}
	if h.setup == 0 {
		h.setup = now
	}
	h.tlsStart = now
}

func (p *Trace) onTLSDone(now int64) {
	h := p.cur()
	if p.state != stAwaiting || h == nil || h.tlsStart == 0 || h.tlsDone != 0 {
		return
	}
	h.tlsDone = now
}

func (p *Trace) onGetConn(now int64) {
	p.closeHop(now)
	p.hops = append(p.hops, hop{getConn: now, preDNS: p.dnsIdle})
	p.dnsIdle = nil
	p.state = stAwaiting
}

func (p *Trace) onGotConn(now int64, reused bool) {
	h := p.cur()
	if p.state != stAwaiting || h == nil {
		return
	}
	h.gotConn = now
	h.reused = reused
	p.state = stConnected
}

func (p *Trace) onWrote(now int64) {
	if h := p.cur(); h != nil && h.gotConn > 0 && h.wrote == 0 {
		h.wrote = now
	}
}

func (p *Trace) onFirstByte(now int64) {
	h := p.cur()
	if h == nil || h.gotConn == 0 || h.first != 0 {
		return
	}
	h.first = now
	if p.firstByte == 0 {
		p.firstByte = now
	}
	p.state = stIdle
}

// Phases returns the canonical phases of the op, which ended at done.
// Every phase is present, zeros included.
//
// Per hop (the request and each redirect it followed):
//
//	blocked   GetConn -> first DNS/connect/TLS event of a new connection,
//	          or GetConn -> GotConn when the connection was reused
//	dns       name lookups for a new connection: made while dialling, or
//	          before the hop asked for a connection (the http adapter
//	          resolves and vets each hop's host itself). Before a reused
//	          connection such a lookup (its cache expired) counts as
//	          blocked instead, so dns stays 0 on reuse.
//	connect   first ConnectStart -> last ConnectDone (new connection only)
//	tls       TLSHandshakeStart -> TLSHandshakeDone (new connection only)
//	sending   GotConn -> WroteRequest
//	waiting   WroteRequest -> GotFirstResponseByte
//	receiving first response byte -> body read (last hop) or -> the next
//	          hop's first event (a redirect response)
//
// The op's phases are the sums over its hops. The intervals are disjoint,
// so the sum never exceeds done minus the first hook. When the server
// answers before the request is fully written (Expect: 100-continue, an
// early error response), waiting is 0 and receiving starts at
// WroteRequest. A phase still open when the op ended (a timeout or an
// error) runs to done, so a failed op carries the time it spent where it
// got stuck.
func (p *Trace) Phases(done int64) map[string]int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	// Hooks can fire after the op ended (a dial left running in the
	// background), so every stamp is clamped to done.
	sp := func(start, end int64) int64 { return span(min(start, done), min(end, done)) }
	sum := func(ivs []ival) (n int64) {
		for _, iv := range ivs {
			n += sp(iv.start, iv.end)
		}
		return n
	}
	out := Empty()
	out[PhaseDNS] = sum(p.dnsIdle)
	if p.dnsDepth > 0 && !p.dnsInHop {
		out[PhaseDNS] += sp(p.dnsStart, done)
	}
	for i := range p.hops {
		h := &p.hops[i]
		last := i == len(p.hops)-1
		end := h.end
		if last || end == 0 {
			end = done
		}
		// Connection setup.
		switch {
		case h.reused:
			out[PhaseBlocked] += sum(h.preDNS) + sp(h.getConn, h.gotConn)
		case h.setup > 0:
			out[PhaseBlocked] += sp(h.getConn, h.setup)
			out[PhaseDNS] += sum(h.preDNS) + sum(h.dns)
			out[PhaseConnect] += sp(h.connStart, h.connDone)
			out[PhaseTLS] += sp(h.tlsStart, h.tlsDone)
			if last && h.gotConn == 0 {
				// Failed or cut off while connecting: charge the
				// step in progress up to done.
				switch {
				case p.dnsDepth > 0 && p.dnsInHop:
					out[PhaseDNS] += sp(p.dnsStart, done)
				case h.connOpen > 0:
					// An attempt is still open: from the last
					// finished attempt (or the first start) to done.
					out[PhaseConnect] += sp(max(h.connStart, h.connDone), done)
				case h.tlsStart > 0 && h.tlsDone == 0:
					out[PhaseTLS] += sp(h.tlsStart, done)
				}
			}
		case h.gotConn > 0:
			// A new connection another request dialled.
			out[PhaseDNS] += sum(h.preDNS)
			out[PhaseBlocked] += sp(h.getConn, h.gotConn)
		default:
			out[PhaseDNS] += sum(h.preDNS)
			out[PhaseBlocked] += sp(h.getConn, end)
		}
		if h.gotConn == 0 {
			continue
		}
		// Request and response.
		switch {
		case h.wrote > 0:
			out[PhaseSending] += sp(h.gotConn, h.wrote)
		case h.first > 0:
			out[PhaseSending] += sp(h.gotConn, h.first)
		default:
			out[PhaseSending] += sp(h.gotConn, end)
		}
		switch {
		case h.first > 0:
			out[PhaseWaiting] += sp(h.wrote, h.first)
			out[PhaseReceiving] += sp(max(h.first, h.wrote), end)
		case h.wrote > 0:
			out[PhaseWaiting] += sp(h.wrote, end)
		}
	}
	return out
}

// First returns the op's first response byte (of any hop), or 0.
func (p *Trace) First() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.firstByte
}

// Empty returns every canonical phase at 0.
func Empty() map[string]int64 {
	return map[string]int64{
		PhaseBlocked: 0, PhaseDNS: 0, PhaseConnect: 0, PhaseTLS: 0,
		PhaseSending: 0, PhaseWaiting: 0, PhaseReceiving: 0,
	}
}

// ival is a measured interval.
type ival struct{ start, end int64 }

func span(start, end int64) int64 {
	if start == 0 || end == 0 || end < start {
		return 0
	}
	return end - start
}
