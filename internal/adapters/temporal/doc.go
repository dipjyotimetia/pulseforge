// Package temporal is the built-in Temporal Call adapter.
//
// It implements port.Builtin and talks to a Client: MemClient in memory, or
// HTTPClient against a real cluster's HTTP API (PULSEFORGE_TEMPORAL_HTTP).
// This package does not import the Temporal SDK, the interpreter, or the CLI.
package temporal
