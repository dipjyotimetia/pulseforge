// Package sdk hosts an adapter behind adapter contract v0.
//
// Serve owns credit accounting, cancellation, sessions, and the Execute
// bidi stream. A Handler runs a single operation and never sees stream framing.
package sdk
