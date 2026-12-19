// Package opmeta carries per-operation metadata between the interpreter, the
// run's adapter wrapper and adapters through the call context, without
// widening the adapter port or the adapter protocol.
//
// The interpreter attaches an *Op to the context of every adapter call. An
// adapter that knows how many bytes it put on and took off the wire reports
// them with AddBytes; adapters that do not are simply counted as zero.
package opmeta

import (
	"context"
	"sync"
	"sync/atomic"

	planv0 "github.com/dipjyotimetia/typhon/contracts/plan/v0"
)

// Op is one adapter operation in flight.
type Op struct {
	// Step is the plan step being executed.
	Step *planv0.Step

	sent atomic.Int64
	recv atomic.Int64

	// Unbound is set when nothing in the plan reads this op's response
	// beyond its status, timing and bytes: it has no capture rules and no
	// bind step can see its outcome. An adapter may then skip building the
	// response capture (headers and body). Unset means build it as usual.
	Unbound bool

	// idem is the run's idempotency key for the call (see
	// WithIdempotencyKey). Set before the call starts and read only by it.
	idem string
}

type ctxKey struct{}

// With returns ctx carrying op.
func With(ctx context.Context, op *Op) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, ctxKey{}, op)
}

// From returns the operation attached to ctx, or nil.
func From(ctx context.Context) *Op {
	if ctx == nil {
		return nil
	}
	op, _ := ctx.Value(ctxKey{}).(*Op)
	return op
}

// WithIdempotencyKey returns ctx carrying key as the call's idempotency
// key. It reuses the operation already attached to ctx, so the common path
// adds no context.
func WithIdempotencyKey(ctx context.Context, key string) context.Context {
	if op := From(ctx); op != nil {
		op.idem = key
		return ctx
	}
	return With(ctx, &Op{idem: key})
}

// IdempotencyKey is the call's idempotency key from ctx, or "".
func IdempotencyKey(ctx context.Context) string {
	if op := From(ctx); op != nil {
		return op.idem
	}
	return ""
}

type connGroupKey struct{}

// WithConnGroup returns ctx naming the connection group of the calls made
// under it: a closed-loop user's iterations share one, so an adapter that
// keeps connections per user (the HTTP adapter's connectionMode: perUser)
// or spreads users over connection pools keeps a user on the same ones.
func WithConnGroup(ctx context.Context, group string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, connGroupKey{}, group)
}

// ConnGroup is the connection group from ctx, or "" when the caller set
// none (each journey is its own).
func ConnGroup(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	g, _ := ctx.Value(connGroupKey{}).(string)
	return g
}

// AddBytes adds request and response bytes to the operation in ctx. It is a
// no-op when ctx carries no operation.
func AddBytes(ctx context.Context, sent, recv int64) {
	op := From(ctx)
	if op == nil {
		return
	}
	if sent > 0 {
		op.sent.Add(sent)
	}
	if recv > 0 {
		op.recv.Add(recv)
	}
}

// Bytes reports the bytes sent and received so far. A nil op reports zero.
func (o *Op) Bytes() (sent, recv int64) {
	if o == nil {
		return 0, 0
	}
	return o.sent.Load(), o.recv.Load()
}

// Canonical phase names (k6-aligned) an adapter reports in
// adapterv0.Outcome.PhasesNano, in wire order. See contracts/TIMING.md.
const (
	// PhaseBlocked is time spent waiting for a connection or stream slot
	// before the request could start (HTTP pool wait, gRPC conn ready).
	PhaseBlocked = "blocked"
	// PhaseDNS is name resolution for a new connection; 0 when reused.
	PhaseDNS = "dns"
	// PhaseConnect is the TCP connect of a new connection; 0 when reused.
	PhaseConnect = "connect"
	// PhaseTLS is the TLS handshake of a new connection; 0 when reused.
	PhaseTLS = "tls"
	// PhaseSending is writing the request (headers and body) onto the wire.
	PhaseSending = "sending"
	// PhaseWaiting is request fully written to first response byte (TTFB).
	PhaseWaiting = "waiting"
	// PhaseReceiving is first response byte to last byte read.
	PhaseReceiving = "receiving"
)

// NumPhases is the number of canonical phases.
const NumPhases = 7

// Phases lists the canonical phases in order. Phases[i] is the phase whose
// PhaseIndex is i. Treat it as read-only.
var Phases = []string{
	PhaseBlocked, PhaseDNS, PhaseConnect, PhaseTLS, PhaseSending, PhaseWaiting, PhaseReceiving,
}

// MaxPhaseNames caps the distinct phase names (canonical and extra) the
// engine keeps per run; further names are ignored.
const MaxPhaseNames = 16

// PhaseIndex returns the canonical index of name, or -1 when name is not a
// canonical phase.
func PhaseIndex(name string) int {
	switch name {
	case PhaseBlocked:
		return 0
	case PhaseDNS:
		return 1
	case PhaseConnect:
		return 2
	case PhaseTLS:
		return 3
	case PhaseSending:
		return 4
	case PhaseWaiting:
		return 5
	case PhaseReceiving:
		return 6
	}
	return -1
}

// ValidPhaseName reports whether name is acceptable as a phase name: a
// canonical phase or a protocol-specific extra matching ^[a-z][a-z0-9_]{0,31}$.
func ValidPhaseName(name string) bool {
	if len(name) == 0 || len(name) > 32 || name[0] < 'a' || name[0] > 'z' {
		return false
	}
	for i := 1; i < len(name); i++ {
		c := name[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '_' {
			return false
		}
	}
	return true
}

// Phase is one named phase duration in nanoseconds.
type Phase struct {
	Name  string
	Nanos int64
}

// PhaseSet is one operation's phase durations. Canonical phases live in a
// fixed array so the hot path does not allocate; protocol-specific extras,
// which are rare, go in Extra. The zero value is an empty set.
type PhaseSet struct {
	// Nanos[i] is the duration of canonical phase Phases[i]; it is only
	// meaningful when bit i of Mask is set.
	Nanos [NumPhases]int64
	// Mask has bit i set when the adapter reported canonical phase i.
	Mask uint8
	// Extra are reported non-canonical phases with valid names, in name
	// order. Nil when there are none.
	Extra []Phase
}

// PhasesFrom builds a PhaseSet from an adapter's Outcome.PhasesNano.
// Names that are not valid phase names are dropped, and negative
// durations count as 0. Extras beyond MaxPhaseNames-NumPhases are dropped.
func PhasesFrom(m map[string]int64) PhaseSet {
	var ps PhaseSet
	for name, v := range m {
		v = max(v, 0)
		if i := PhaseIndex(name); i >= 0 {
			ps.Nanos[i] = v
			ps.Mask |= 1 << i
			continue
		}
		if !ValidPhaseName(name) || len(ps.Extra) >= MaxPhaseNames-NumPhases {
			continue
		}
		ps.Extra = append(ps.Extra, Phase{Name: name, Nanos: v})
	}
	if len(ps.Extra) > 1 {
		sortPhases(ps.Extra)
	}
	return ps
}

// sortPhases sorts a short slice by name (insertion sort: it holds at most
// a handful of entries, and this avoids the sort package's closure).
func sortPhases(p []Phase) {
	for i := 1; i < len(p); i++ {
		for j := i; j > 0 && p[j].Name < p[j-1].Name; j-- {
			p[j], p[j-1] = p[j-1], p[j]
		}
	}
}

// Has reports whether canonical phase i was reported.
func (s *PhaseSet) Has(i int) bool { return i >= 0 && i < NumPhases && s.Mask&(1<<i) != 0 }

// Empty reports whether no phase was reported.
func (s *PhaseSet) Empty() bool { return s.Mask == 0 && len(s.Extra) == 0 }

// Each calls fn for every reported phase: the canonical ones in Phases
// order, then the extras.
func (s *PhaseSet) Each(fn func(name string, nanos int64)) {
	for i := range NumPhases {
		if s.Mask&(1<<i) != 0 {
			fn(Phases[i], s.Nanos[i])
		}
	}
	for _, p := range s.Extra {
		fn(p.Name, p.Nanos)
	}
}

// PhaseNames admits the extra (non-canonical) phase names of one run, up to
// MaxPhaseNames distinct names including the canonical ones. It is safe
// for concurrent use; the zero value is ready.
type PhaseNames struct {
	mu    sync.Mutex
	extra map[string]bool
}

// Filter drops, in place, the extras of s whose names are not admitted,
// admitting new names while there is room. Canonical phases always pass.
func (n *PhaseNames) Filter(s *PhaseSet) {
	if len(s.Extra) == 0 {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.extra == nil {
		n.extra = map[string]bool{}
	}
	kept := s.Extra[:0]
	for _, p := range s.Extra {
		if !n.extra[p.Name] {
			if len(n.extra) >= MaxPhaseNames-NumPhases {
				continue
			}
			n.extra[p.Name] = true
		}
		kept = append(kept, p)
	}
	if len(kept) == 0 {
		kept = nil
	}
	s.Extra = kept
}

// Unbound reports whether ctx's operation has a response nothing reads
// (Op.Unbound).
func Unbound(ctx context.Context) bool {
	op := From(ctx)
	return op != nil && op.Unbound
}
