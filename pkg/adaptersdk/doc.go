// Package adaptersdk hosts an adapter behind adapter contract v0.
//
// Serve owns credit accounting, cancellation, sessions, and the Execute
// bidi stream. A Handler runs a single operation and never sees stream framing.
// NewServer gives the same loop to a host that runs its own grpc.Server. A
// Handler that also implements Subscriber serves the Subscribe RPC.
//
// Deadlines: an operation's deadline is Unix nanoseconds. An operation
// still queued for credit when its deadline passes is answered TIMEOUT
// without reaching the Handler; a running one has its context cancelled at
// the deadline plus DeadlineGrace. A Handler that returns
// context.DeadlineExceeded (or wraps it) is reported TIMEOUT, and
// context.Canceled CANCELLED. Stamps come from MonoNano.
//
// Timing and bytes: a Handler reports where an operation's time went in
// Outcome.PhasesNano, using the canonical phase names (blocked, dns,
// connect, tls, sending, waiting, receiving; see contracts/TIMING.md) for
// every phase that applies to its protocol, zeros included, plus any
// protocol-specific names matching ^[a-z][a-z0-9_]{0,31}$. It reports the
// bytes it put on and took off the wire in Outcome.BytesSent and
// Outcome.BytesReceived. Serve passes all of them to the engine unchanged.
package adaptersdk
