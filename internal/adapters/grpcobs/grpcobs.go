// Package grpcobs measures the phases and bytes of client RPCs from grpc-go's
// stats.Handler events, for the grpc and grpcstream adapters.
//
// One Handler is installed per grpc.ClientConn (grpc.WithStatsHandler). It
// remembers when the connection's transport last came up (ConnBegin) and
// feeds the per-RPC events to the *Call an adapter put in the call's context
// with WithCall. RPCs without a Call (reflection, health) cost one context
// lookup and are otherwise ignored.
package grpcobs

import (
	"context"
	"sync"
	"time"

	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
)

// Canonical phase names (engine/opmeta.Phases) reported for an RPC. gRPC
// does not expose DNS and TLS separately: they are part of connect.
const (
	PhaseBlocked   = "blocked"
	PhaseConnect   = "connect"
	PhaseSending   = "sending"
	PhaseWaiting   = "waiting"
	PhaseReceiving = "receiving"
)

// Handler is a stats.Handler for one client connection.
type Handler struct {
	mu sync.Mutex
	up time.Time // last ConnBegin: the transport is ready
}

var _ stats.Handler = (*Handler)(nil)

// Up returns when the connection's transport last became ready (zero if it
// never did).
func (h *Handler) Up() time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.up
}

// TagConn implements stats.Handler.
func (h *Handler) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }

// HandleConn implements stats.Handler.
func (h *Handler) HandleConn(_ context.Context, st stats.ConnStats) {
	if _, ok := st.(*stats.ConnBegin); ok {
		t := now()
		h.mu.Lock()
		h.up = t
		h.mu.Unlock()
	}
}

// TagRPC implements stats.Handler.
func (h *Handler) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context { return ctx }

// HandleRPC implements stats.Handler.
func (h *Handler) HandleRPC(ctx context.Context, st stats.RPCStats) {
	if c, _ := ctx.Value(callKey{}).(*Call); c != nil {
		c.handle(st)
	}
}

// now is the clock for events that carry no time of their own.
var now = time.Now

type callKey struct{}

// WithCall returns ctx whose RPCs report to c.
func WithCall(ctx context.Context, c *Call) context.Context {
	return context.WithValue(ctx, callKey{}, c)
}

// Call collects one RPC's events. Start it with Begin before the RPC and
// read it after the RPC returned.
type Call struct {
	mu sync.Mutex
	// connWait is when the op first needed the connection; ready is
	// whether it was ready then; conn is its handler.
	connWait time.Time
	ready    bool
	conn     *Handler

	begin     time.Time // first attempt began
	picked    time.Time // a blocked pick got a ready transport
	outHeader time.Time // the last attempt's stream was created
	lastSent  time.Time // last message sent before the first response
	firstResp time.Time // first response header, message or trailer
	end       time.Time

	sent, recv int64
}

// Begin records that the op needs conn now and whether conn is ready.
func (c *Call) Begin(conn *Handler, ready bool) {
	c.mu.Lock()
	c.connWait = now()
	c.ready = ready
	c.conn = conn
	c.mu.Unlock()
}

func (c *Call) handle(st stats.RPCStats) {
	now := now()
	c.mu.Lock()
	defer c.mu.Unlock()
	switch s := st.(type) {
	case *stats.Begin:
		if c.begin.IsZero() {
			c.begin = s.BeginTime
		}
	case *stats.DelayedPickComplete:
		c.picked = now
	case *stats.OutHeader:
		// A transparent retry opens a new stream: time the one that
		// went through.
		c.outHeader = now
		c.lastSent = time.Time{}
		c.firstResp = time.Time{}
		c.sent += headerBytes(s.Header) + pseudoBytes(s)
	case *stats.OutPayload:
		if c.firstResp.IsZero() {
			c.lastSent = s.SentTime
		}
		c.sent += int64(s.WireLength)
	case *stats.InHeader:
		c.respond(now)
		c.recv += headerBytes(s.Header)
	case *stats.InPayload:
		c.respond(s.RecvTime)
		c.recv += int64(s.WireLength)
	case *stats.InTrailer:
		c.respond(now)
		c.recv += headerBytes(s.Trailer)
	case *stats.End:
		c.end = s.EndTime
	}
}

func (c *Call) respond(t time.Time) {
	if c.firstResp.IsZero() && !c.outHeader.IsZero() {
		c.firstResp = t
	}
}

// Bytes returns the bytes the RPC put on and took off the wire: gRPC
// messages as framed (5-byte prefix plus the possibly compressed message)
// and header fields as name plus value. HPACK and HTTP/2 framing are not
// counted.
func (c *Call) Bytes() (sent, recv int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sent, c.recv
}

// FirstResponse returns when the first response header, message or
// trailer arrived, in mono, or 0.
func (c *Call) FirstResponse(mono func(time.Time) int64) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.firstResp.IsZero() {
		return 0
	}
	return mono(c.firstResp)
}

// Phases returns the RPC's phases, every name present. done is when the op
// ended; mono converts a time to the adapter's monotonic nanoseconds. Every
// stamp is clamped to done, and the intervals are disjoint:
//
//	connect   when the connection was not ready as the op began and came
//	          up during it: op needed it -> transport ready (ConnBegin,
//	          or the blocked pick completing if later); name resolution,
//	          TCP, TLS and the HTTP/2 preface are not separated. If the RPC began but the connection never came
//	          up: -> End.
//	blocked   Begin (or connection ready, if later) -> stream created
//	          (OutHeader): picking a ready connection and waiting for a
//	          stream slot under MaxConcurrentStreams
//	sending   stream created -> last message sent before the first
//	          response (for a unary call, the request message)
//	waiting   that -> first response header, message or trailer
//	receiving first response -> End (the last message and the trailers)
//
// A phase still open when the op ended runs to done.
func (c *Call) Phases(done int64, mono func(time.Time) int64) map[string]int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	at := func(t time.Time) int64 {
		if t.IsZero() {
			return 0
		}
		return min(mono(t), done)
	}
	out := map[string]int64{PhaseBlocked: 0, PhaseConnect: 0, PhaseSending: 0, PhaseWaiting: 0, PhaseReceiving: 0}
	wait, begin, hdr := at(c.connWait), at(c.begin), at(c.outHeader)
	sent, resp, end := at(c.lastSent), at(c.firstResp), at(c.end)
	if end == 0 {
		end = done
	}
	var up int64
	if c.conn != nil {
		up = at(c.conn.Up())
	}
	stream := hdr // where blocked ends
	if stream == 0 {
		stream = end
	}
	switch {
	case !c.ready && up >= wait && wait > 0 && up <= stream:
		// The transport is up at ConnBegin but is ready for calls
		// only once the server's settings arrived: the blocked pick
		// completing marks that.
		if p := at(c.picked); p > up && p <= stream {
			up = p
		}
		out[PhaseConnect] = span(wait, up)
		if begin > 0 {
			out[PhaseBlocked] = span(max(begin, up), stream)
		}
	case !c.ready && begin > 0 && hdr == 0:
		out[PhaseConnect] = span(wait, end)
	default:
		out[PhaseBlocked] = span(begin, stream)
	}
	if hdr == 0 {
		return out
	}
	switch {
	case sent > 0:
		out[PhaseSending] = span(hdr, sent)
	case resp > 0:
		out[PhaseSending] = span(hdr, resp)
	default:
		out[PhaseSending] = span(hdr, end)
	}
	switch {
	case resp > 0:
		out[PhaseWaiting] = span(sent, resp)
		out[PhaseReceiving] = span(max(resp, sent), end)
	case sent > 0:
		out[PhaseWaiting] = span(sent, end)
	}
	return out
}

func span(start, end int64) int64 {
	if start <= 0 || end <= 0 || end < start {
		return 0
	}
	return end - start
}

func headerBytes(md metadata.MD) int64 {
	var n int64
	for k, vs := range md {
		for _, v := range vs {
			n += int64(len(k) + len(v))
		}
	}
	return n
}

// pseudoBytes counts the request header fields gRPC adds that OutHeader's
// metadata does not carry: :method, :scheme, :path, :authority,
// content-type, te and grpc-encoding. The scheme is counted as "https" and
// the content type without a subtype: an estimate within a few bytes.
func pseudoBytes(s *stats.OutHeader) int64 {
	return int64(len(":method")+len("POST")+len(":scheme")+len("https")+
		len(":path")+len(s.FullMethod)+len(":authority")+len(s.Authority)+
		len("content-type")+len("application/grpc")+len("te")+len("trailers")) +
		int64(encodingBytes(s.Compression))
}

func encodingBytes(c string) int {
	if c == "" {
		return 0
	}
	return len("grpc-encoding") + len(c)
}
