// Package interp executes one Plan v0 session at a time.
//
// The dispatcher is the only code that advances a session program counter,
// writes registers, and calls adapters. Adapter I/O goes through port.AdapterPort.
// This package does not import HTTP or gRPC clients.
package interp
