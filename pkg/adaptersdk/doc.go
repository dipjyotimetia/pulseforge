// Package adaptersdk hosts an adapter behind adapter contract v0.
//
// Serve owns credit accounting, cancellation, sessions, and the Execute
// bidi stream. A Handler runs a single operation and never sees stream framing.
//
// Timing and bytes: a Handler reports where an operation's time went in
// Outcome.PhasesNano, using the canonical phase names (blocked, dns,
// connect, tls, sending, waiting, receiving; see contracts/TIMING.md) for
// every phase that applies to its protocol, zeros included, plus any
// protocol-specific names matching ^[a-z][a-z0-9_]{0,31}$. It reports the
// bytes it put on and took off the wire in Outcome.BytesSent and
// Outcome.BytesReceived. Serve passes all of them to the engine unchanged.
package adaptersdk
